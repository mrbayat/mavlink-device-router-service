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

// logPolicySnapshot prints the active router_config for operator debugging.
func logPolicySnapshot(log io.Writer, source string, revision int64, snap policy.Snapshot) {
	cfg := snap.RouterConfig
	logPolicy(log, "event=policy_snapshot source=%s revision=%d dm_link=%d gcs_controller=%d connections=%d\n",
		source, revision, len(cfg.DMLink), len(cfg.GCSController), len(cfg.Connections))
	for _, ep := range cfg.DMLink {
		logPolicy(log, "event=policy_dm_link id=%s fingerprint=%s\n", ep.ID, ep.Fingerprint)
	}
	for _, ep := range cfg.GCSController {
		logPolicy(log, "event=policy_gcs_controller id=%s fingerprint=%s\n", ep.ID, ep.Fingerprint)
	}
	for _, c := range cfg.Connections {
		logPolicy(log, "event=policy_connection dm_link=%s gcs=%s mode=%s\n", c.DMLink, c.GCS, c.Mode)
	}
}

func fileFromSnapshot(snap policy.Snapshot) *File {
	cfg := snap.RouterConfig
	n := len(cfg.DMLink) + len(cfg.GCSController)
	table := make(mtls.Table, n)
	byID := make(map[string]mtls.Identity, n)
	grants := make(map[grantKey]struct{}, len(cfg.Connections))
	for _, ep := range cfg.DMLink {
		ident := mtls.Identity{ID: ep.ID, Role: mtls.RoleDevice, Fingerprint: ep.Fingerprint}
		table[ep.Fingerprint] = ident
		byID[ep.ID] = ident
	}
	for _, ep := range cfg.GCSController {
		ident := mtls.Identity{ID: ep.ID, Role: mtls.RoleGCS, Fingerprint: ep.Fingerprint}
		table[ep.Fingerprint] = ident
		byID[ep.ID] = ident
	}
	for _, c := range cfg.Connections {
		grants[grantKey{Device: c.DMLink, GCS: c.GCS}] = struct{}{}
	}
	return &File{Idents: table, ByID: byID, Grants: grants}
}

func fileFromRecord(rec policy.Record) (*File, error) {
	if err := policy.ValidateRecord(rec); err != nil {
		return nil, err
	}
	return fileFromSnapshot(rec.Snapshot), nil
}
