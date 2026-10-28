package router

import (
	"context"
	"errors"
	"fmt"
	"io"

	"mavlink-device-router-service/internal/policy"
	"mavlink-device-router-service/mtls"
)

// ApplyPublished persists a router.policy.published body and Apply only after a successful write.
func ApplyPublished(ctx context.Context, r *Router, store policy.Store, raw []byte) error {
	_, _, err := acceptAndApply(ctx, r, store, raw)
	return err
}

// applyKafkaPolicy is the consumer handler. Invalid bodies and revision conflicts
// are skipped so a poison message does not block the partition. Transient store
// errors are returned so the offset stays unmarked.
func applyKafkaPolicy(ctx context.Context, r *Router, store policy.Store, log io.Writer, raw []byte) error {
	pub, dec, err := acceptAndApply(ctx, r, store, raw)
	if err != nil {
		if isPoisonPolicy(err) {
			logPolicy(log, "kafka policy rejected: %v\n", err)
			return nil
		}
		return err
	}
	logPolicy(log, "kafka policy revision=%d decision=%s\n", pub.Revision, dec)
	if dec == policy.DecisionApplied {
		logPolicySnapshot(log, "kafka", pub.Revision, pub.Snapshot)
	}
	return nil
}

func acceptAndApply(ctx context.Context, r *Router, store policy.Store, raw []byte) (policy.Published, policy.Decision, error) {
	pub, dec, err := policy.Accept(ctx, store, raw)
	if err != nil {
		return policy.Published{}, 0, err
	}
	if dec == policy.DecisionApplied {
		r.Apply(fileFromSnapshot(pub.Snapshot))
	}
	return pub, dec, nil
}

func isPoisonPolicy(err error) bool {
	return errors.Is(err, policy.ErrInvalidSnapshot) || errors.Is(err, policy.ErrRevisionConflict)
}

func logPolicy(log io.Writer, format string, args ...any) {
	if log == nil {
		return
	}
	fmt.Fprintf(log, format, args...)
}

// logPolicySnapshot prints the active identities and grants for operator debugging.
func logPolicySnapshot(log io.Writer, source string, revision int64, snap policy.Snapshot) {
	logPolicy(log, "event=policy_snapshot source=%s revision=%d identities=%d grants=%d\n",
		source, revision, len(snap.Identities), len(snap.Grants))
	for _, id := range snap.Identities {
		logPolicy(log, "event=policy_identity id=%s role=%s fingerprint=%s\n",
			id.ID, id.Role, id.Fingerprint)
	}
	for _, g := range snap.Grants {
		logPolicy(log, "event=policy_grant device=%s gcs=%s mode=%s\n",
			g.Device, g.GCS, g.Mode)
	}
}

func fileFromSnapshot(snap policy.Snapshot) *File {
	table := make(mtls.Table, len(snap.Identities))
	byID := make(map[string]mtls.Identity, len(snap.Identities))
	grants := make(map[grantKey]struct{}, len(snap.Grants))
	for _, id := range snap.Identities {
		ident := mtls.Identity{ID: id.ID, Role: id.Role, Fingerprint: id.Fingerprint}
		table[id.Fingerprint] = ident
		byID[id.ID] = ident
	}
	for _, g := range snap.Grants {
		grants[grantKey{Device: g.Device, GCS: g.GCS}] = struct{}{}
	}
	return &File{Idents: table, ByID: byID, Grants: grants}
}

func fileFromRecord(rec policy.Record) (*File, error) {
	if err := policy.ValidateRecord(rec); err != nil {
		return nil, err
	}
	return fileFromSnapshot(rec.Snapshot), nil
}
