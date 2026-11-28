package codex

import (
	"bytes"
	"context"

	"github.com/kingpinXD/factory/internal/phasetime"
)

// Stderr is diagnostic only. Consume all bytes while retaining a fixed prefix,
// so an oversized or malformed report cannot fail an otherwise valid tool.
type timingStderr struct{ buffer bytes.Buffer }

func (b *timingStderr) Bytes() []byte { return b.buffer.Bytes() }

func (b *timingStderr) Write(data []byte) (int, error) {
	n := len(data)
	if remaining := 8192 - b.buffer.Len(); remaining > 0 {
		_, _ = b.buffer.Write(data[:min(remaining, n)])
	}
	return n, nil
}

func replyHelperTimed(ctx context.Context, p *Protocol, event Message, result any, err error) error {
	done := phasetime.Start(ctx, phasetime.Reply)
	defer done()
	return p.Reply(ctx, event, result, err)
}
