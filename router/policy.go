package router

import (
	"context"

	"mavlink-device-router-service/internal/policy"
	"mavlink-device-router-service/mtls"
)

// ApplyPublished persists a router.policy.published body and Apply only after a successful write.
func ApplyPublished(ctx context.Context, r *Router, store policy.Store, raw []byte) error {
	pub, dec, err := policy.Accept(ctx, store, raw)
	if err != nil {
		return err
	}
	if dec == policy.DecisionApplied {
		r.Apply(fileFromSnapshot(pub.Snapshot))
	}
	return nil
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
