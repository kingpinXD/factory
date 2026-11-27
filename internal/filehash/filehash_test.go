package filehash

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func fixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "binary")
	if err := os.WriteFile(path, []byte("original"), 0755); err != nil {
		t.Fatal(err)
	}
	return path
}
func mustSum(t *testing.T, c *cache, path string) [32]byte {
	t.Helper()
	sum, err := c.sum(path, Options{Executable: true})
	if err != nil {
		t.Fatal(err)
	}
	return sum
}
func TestUnchangedFileHashesOnce(t *testing.T) {
	path, c := fixture(t), newCache(128)
	calls := 0
	c.hash = func(f *os.File) ([32]byte, error) { calls++; return hashFile(f) }
	first := mustSum(t, c, path)
	if got := mustSum(t, c, path); got != first {
		t.Fatal("unchanged digest changed")
	}
	if calls != 1 {
		t.Fatalf("full-file hashes = %d, want 1", calls)
	}
}
func TestChangedFilesInvalidateCache(t *testing.T) {
	for _, change := range []string{"restored mtime", "replacement", "chmod", "delete", "symlink"} {
		t.Run(change, func(t *testing.T) {
			path, c := fixture(t), newCache(128)
			first := mustSum(t, c, path)
			before, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "restored mtime":
				if err := os.WriteFile(path, []byte("modified"), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(path, before.ModTime(), before.ModTime()); err != nil {
					t.Fatal(err)
				}
			case "replacement":
				replacement := path + ".new"
				if err := os.WriteFile(replacement, []byte("modified"), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(replacement, before.ModTime(), before.ModTime()); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(replacement, path); err != nil {
					t.Fatal(err)
				}
			case "chmod":
				if err := os.Chmod(path, 0644); err != nil {
					t.Fatal(err)
				}
			case "delete":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				replacement := path + ".new"
				if err := os.WriteFile(replacement, []byte("modified"), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(replacement, path); err != nil {
					t.Fatal(err)
				}
			}
			got, err := c.sum(path, Options{Executable: true})
			if change == "chmod" || change == "delete" {
				if err == nil {
					t.Fatal("invalid binary accepted after cache fill")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if got == first || got != sha256.Sum256(data) {
					t.Fatal("changed binary returned cached fingerprint")
				}
			}
		})
	}
}
func TestUnstableAndFailedHashesAreNotCached(t *testing.T) {
	for _, change := range []string{"grow", "shrink", "replace", "error"} {
		t.Run(change, func(t *testing.T) {
			path, c := fixture(t), newCache(128)
			calls := 0
			c.hash = func(f *os.File) ([32]byte, error) {
				calls++
				result, err := hashFile(f)
				if calls != 1 {
					return result, err
				}
				switch change {
				case "grow":
					err = os.WriteFile(path, []byte("longer contents"), 0755)
				case "shrink":
					err = os.WriteFile(path, []byte("short"), 0755)
				case "replace":
					err = os.WriteFile(path+".new", []byte("modified"), 0755)
					if err == nil {
						err = os.Rename(path+".new", path)
					}
				case "error":
					err = errors.New("read failed")
				}
				if err != nil {
					return [32]byte{}, err
				}
				return result, nil
			}
			if _, err := c.sum(path, Options{Executable: true}); err == nil {
				t.Fatal("unstable or failed read accepted")
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if got := mustSum(t, c, path); got != sha256.Sum256(data) {
				t.Fatal("failed read populated cache")
			}
			if calls != 2 {
				t.Fatalf("full-file hashes = %d, want 2", calls)
			}
		})
	}
}
func TestConcurrentCallsShareOneHash(t *testing.T) {
	path, c := fixture(t), newCache(128)
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	c.hash = func(f *os.File) ([32]byte, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return hashFile(f)
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() { mustSum(t, c, path) })
	}
	<-started
	time.Sleep(5 * time.Millisecond)
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("full-file hashes = %d, want 1", calls.Load())
	}
}
func TestCacheEvictsOldEntries(t *testing.T) {
	c := newCache(2)
	calls := 0
	c.hash = func(f *os.File) ([32]byte, error) { calls++; return hashFile(f) }
	first := fixture(t)
	mustSum(t, c, first)
	mustSum(t, c, fixture(t))
	mustSum(t, c, fixture(t))
	mustSum(t, c, first)
	if calls != 4 {
		t.Fatalf("full-file hashes = %d, want 4 after eviction", calls)
	}
}

func TestCachedDigestDoesNotBypassCallerGuards(t *testing.T) {
	path, c := fixture(t), newCache(128)
	if _, err := c.sum(path, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.sum(path, Options{MaxSize: 1}); !errors.Is(err, ErrInvalidFile) {
		t.Fatalf("size limit error = %v", err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.sum(path, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.sum(path, Options{Executable: true}); !errors.Is(err, ErrInvalidFile) {
		t.Fatalf("executable guard error = %v", err)
	}
	if _, err := c.sum(filepath.Dir(path), Options{}); !errors.Is(err, ErrInvalidFile) {
		t.Fatalf("regular file guard error = %v", err)
	}
}
