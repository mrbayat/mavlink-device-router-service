package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"mavlink-device-router-service/internal/policy"
)

// errPersistRetry rolls the current transaction back so Persist can decide again.
// A unique violation aborts the transaction, so it must not be committed.
var errPersistRetry = errors.New("postgres: persist retry")

const (
	sqlLock = `
SELECT revision, snapshot, snapshot_hash, published_at, applied_at
FROM router_policy_state
WHERE id = 1
FOR UPDATE`

	sqlInsert = `
INSERT INTO router_policy_state (
	id, revision, snapshot, snapshot_hash, published_at, applied_at, updated_at
) VALUES (1, $1, $2::jsonb, $3, $4, $5, $5)`

	sqlUpdate = `
UPDATE router_policy_state
SET revision = $1,
	snapshot = $2::jsonb,
	snapshot_hash = $3,
	published_at = $4,
	applied_at = $5,
	updated_at = $5
WHERE id = 1 AND revision = $6`

	sqlLoad = `
SELECT revision, snapshot, snapshot_hash, published_at, applied_at
FROM router_policy_state
WHERE id = 1`
)

// Store is the last applied policy row.
type Store struct {
	pool *Pool
}

// NewStore uses the single pool.
func NewStore(pool *Pool) *Store {
	return &Store{pool: pool}
}

// Load returns the stored row if present.
func (s *Store) Load(ctx context.Context) (policy.Record, bool, error) {
	rec, err := scanRecord(s.pool.queryRow(ctx, sqlLoad))
	if errors.Is(err, pgx.ErrNoRows) {
		return policy.Record{}, false, nil
	}
	if err != nil {
		return policy.Record{}, false, err
	}
	return rec, true, nil
}

// Persist decides and writes inside one transaction with FOR UPDATE.
func (s *Store) Persist(ctx context.Context, pub policy.Published) (policy.Decision, error) {
	for {
		var dec policy.Decision
		retry := false
		err := s.pool.withTx(ctx, func(ctx context.Context) error {
			row, ok, err := s.lock(ctx)
			if err != nil {
				return err
			}
			now := time.Now().UTC()
			if !ok || pub.Revision > row.Revision {
				seen := int64(0)
				if ok {
					seen = row.Revision
				}
				n, err := s.write(ctx, pub, seen, now)
				if err != nil {
					return err
				}
				if n == 0 {
					retry = true
					return nil
				}
				dec = policy.DecisionApplied
				return nil
			}
			if pub.Revision == row.Revision {
				if pub.Hash == row.Hash {
					dec = policy.DecisionUnchanged
					return nil
				}
				return policy.ErrRevisionConflict
			}
			dec = policy.DecisionIgnoredOlder
			return nil
		})
		if errors.Is(err, errPersistRetry) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if retry {
			continue
		}
		return dec, nil
	}
}

func (s *Store) lock(ctx context.Context) (policy.Record, bool, error) {
	rec, err := scanRecord(s.pool.queryRow(ctx, sqlLock))
	if errors.Is(err, pgx.ErrNoRows) {
		return policy.Record{}, false, nil
	}
	if err != nil {
		return policy.Record{}, false, err
	}
	return rec, true, nil
}

func (s *Store) write(ctx context.Context, pub policy.Published, seen int64, now time.Time) (int64, error) {
	snap, err := json.Marshal(pub.Snapshot)
	if err != nil {
		return 0, err
	}
	if seen == 0 {
		tag, err := s.pool.exec(ctx, sqlInsert, pub.Revision, snap, pub.Hash, pub.PublishedAt.UTC(), now)
		if err != nil {
			return 0, mapWriteErr(err)
		}
		return tag.RowsAffected(), nil
	}
	tag, err := s.pool.exec(ctx, sqlUpdate, pub.Revision, snap, pub.Hash, pub.PublishedAt.UTC(), now, seen)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func mapWriteErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return errPersistRetry
	}
	return err
}

func scanRecord(row interface{ Scan(dest ...any) error }) (policy.Record, error) {
	var rec policy.Record
	var snap []byte
	if err := row.Scan(&rec.Revision, &snap, &rec.Hash, &rec.PublishedAt, &rec.AppliedAt); err != nil {
		return policy.Record{}, err
	}
	parsed, err := policy.ParseSnapshot(snap)
	if err != nil {
		return policy.Record{}, err
	}
	rec.Snapshot = parsed
	rec.PublishedAt = rec.PublishedAt.UTC()
	rec.AppliedAt = rec.AppliedAt.UTC()
	return rec, nil
}
