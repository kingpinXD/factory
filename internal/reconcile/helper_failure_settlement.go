package reconcile

import (
	"context"

	"github.com/kingpinXD/factory/internal/codex"
	"github.com/kingpinXD/factory/internal/helper"
)

// Validate the retained failure facts inside the broker's existing transaction.
func (a NativeAuthority) ValidateFailureSettlementLocal(ctx context.Context, job helper.Job, ref helper.FailureSettlementRef) error {
	return (&codex.Backend{Brain: a.Brain}).ValidateFailureSettlementLocal(ctx, job, ref)
}

var _ helper.FailureSettlementAuthority = NativeAuthority{}
