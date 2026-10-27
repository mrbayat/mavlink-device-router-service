package policy

import (
	"context"
	"sync"
	"time"
)

// MemoryStore is an in-process last-applied row for tests.
type MemoryStore struct {
	mu   sync.Mutex
	row  *Record
	Fail error
}

// Load returns the current row.
func (s *MemoryStore) Load(context.Context) (Record, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.row == nil {
		return Record{}, false, nil
	}
	return *s.row, true, nil
}

// Persist applies the revision rules without a database.
func (s *MemoryStore) Persist(_ context.Context, pub Published) (Decision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Fail != nil {
		return 0, s.Fail
	}
	if s.row == nil || pub.Revision > s.row.Revision {
		now := time.Now().UTC()
		s.row = &Record{
			Revision:    pub.Revision,
			Snapshot:    pub.Snapshot,
			Hash:        pub.Hash,
			PublishedAt: pub.PublishedAt,
			AppliedAt:   now,
		}
		return DecisionApplied, nil
	}
	if pub.Revision == s.row.Revision {
		if pub.Hash == s.row.Hash {
			return DecisionUnchanged, nil
		}
		return 0, ErrRevisionConflict
	}
	return DecisionIgnoredOlder, nil
}
