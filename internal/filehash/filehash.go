// Package filehash fingerprints files without re-reading unchanged contents.
package filehash

import (
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"sync"
	"time"
)

// ErrInvalidFile means a file fails the requested type, mode or size checks.
var ErrInvalidFile = errors.New("invalid fingerprint file")

// Options are checked on every call, including cache hits.
type Options struct {
	Executable bool
	MaxSize    int64
}

type identity struct {
	device, inode     uint64
	size              int64
	mode              os.FileMode
	modified, changed time.Time
}

type cache struct {
	mu       sync.Mutex
	entries  map[identity][32]byte
	order    []identity
	pending  map[identity]chan struct{}
	capacity int
	hash     func(*os.File) ([32]byte, error)
}

func newCache(capacity int) *cache {
	return &cache{entries: make(map[identity][32]byte), pending: make(map[identity]chan struct{}), capacity: capacity, hash: hashFile}
}

var processCache = newCache(128)

// Sum reuses a digest only while the open file and its current path retain the
// same device, inode, size, mode, modification time and change time.
func Sum(path string, options Options) ([32]byte, error) { return processCache.sum(path, options) }

func (c *cache) sum(path string, options Options) ([32]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [32]byte{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return [32]byte{}, err
	}
	if !st.Mode().IsRegular() || options.Executable && st.Mode().Perm()&0111 == 0 || options.MaxSize > 0 && st.Size() > options.MaxSize {
		return [32]byte{}, ErrInvalidFile
	}
	before, err := fileIdentity(st)
	if err != nil {
		return [32]byte{}, err
	}
	for {
		if err := unchanged(path, f, before); err != nil {
			return [32]byte{}, err
		}
		c.mu.Lock()
		if digest, ok := c.entries[before]; ok {
			c.mu.Unlock()
			if err := unchanged(path, f, before); err != nil {
				return [32]byte{}, err
			}
			return digest, nil
		}
		if done, ok := c.pending[before]; ok {
			c.mu.Unlock()
			<-done
			continue
		}
		done := make(chan struct{})
		c.pending[before] = done
		c.mu.Unlock()

		digest, err := c.hash(f)
		if err == nil {
			err = unchanged(path, f, before)
		}
		c.mu.Lock()
		if err == nil && c.capacity > 0 {
			if len(c.order) == c.capacity {
				delete(c.entries, c.order[0])
				c.order = c.order[1:]
			}
			c.entries[before] = digest
			c.order = append(c.order, before)
		}
		delete(c.pending, before)
		close(done)
		c.mu.Unlock()
		return digest, err
	}
}

func unchanged(path string, f *os.File, want identity) error {
	opened, err := f.Stat()
	if err != nil {
		return err
	}
	actual, err := fileIdentity(opened)
	if err != nil {
		return err
	}
	if actual != want {
		return errors.New("fingerprint file changed")
	}
	current, err := os.Stat(path)
	if err != nil {
		return err
	}
	actual, err = fileIdentity(current)
	if err != nil {
		return err
	}
	if actual != want {
		return errors.New("fingerprint path changed")
	}
	return nil
}

func hashFile(f *os.File) ([32]byte, error) {
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return [32]byte{}, err
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}
