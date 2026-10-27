package policy

import (
	"context"
	"time"
)

// Decision is the persist outcome for one published policy.
type Decision int

const (
	DecisionApplied Decision = iota
	DecisionUnchanged
	DecisionIgnoredOlder
)

func (d Decision) String() string {
	switch d {
	case DecisionApplied:
		return "applied"
	case DecisionUnchanged:
		return "unchanged"
	case DecisionIgnoredOlder:
		return "ignored_older"
	default:
		return "unknown"
	}
}

// Record is the single stored applied policy row.
type Record struct {
	Revision    int64
	Snapshot    Snapshot
	Hash        string
	PublishedAt time.Time
	AppliedAt   time.Time
}

// Store persists the last applied policy. Comparison is on the stored row, not memory.
type Store interface {
	Load(ctx context.Context) (rec Record, ok bool, err error)
	Persist(ctx context.Context, pub Published) (Decision, error)
}

// Accept validates then persists. The caller Applies only on DecisionApplied.
func Accept(ctx context.Context, store Store, raw []byte) (Published, Decision, error) {
	pub, err := ParseMessage(raw)
	if err != nil {
		return Published{}, 0, err
	}
	dec, err := store.Persist(ctx, pub)
	if err != nil {
		return Published{}, 0, err
	}
	return pub, dec, nil
}
