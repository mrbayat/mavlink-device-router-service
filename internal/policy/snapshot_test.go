package policy_test

import (
	"errors"
	"strconv"
	"testing"

	"mavlink-device-router-service/internal/policy"
)

const (
	fpA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	fpB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func validBody(rev int64, idents, grants string) []byte {
	return []byte(`{
  "event_type": "router.policy.published",
  "revision": ` + strconv.FormatInt(rev, 10) + `,
  "published_at": "2026-10-27T10:00:00Z",
  "identities": ` + idents + `,
  "grants": ` + grants + `
}`)
}

func TestHash_OrderIndependent(t *testing.T) {
	t.Parallel()
	identsA := `[{"id":"gcs-a","role":"gcs","fingerprint":"` + fpB + `"},{"id":"device-a","role":"device","fingerprint":"` + fpA + `"}]`
	identsB := `[{"id":"device-a","role":"device","fingerprint":"` + fpA + `"},{"id":"gcs-a","role":"gcs","fingerprint":"` + fpB + `"}]`
	grantsA := `[{"device":"device-a","gcs":"gcs-a","mode":"full-duplex"}]`
	a, err := policy.ParseMessage(validBody(1, identsA, grantsA))
	if err != nil {
		t.Fatal(err)
	}
	b, err := policy.ParseMessage(validBody(1, identsB, grantsA))
	if err != nil {
		t.Fatal(err)
	}
	if a.Hash == "" || a.Hash != b.Hash {
		t.Fatalf("hash %q vs %q", a.Hash, b.Hash)
	}
}

func TestParseMessage_RejectsInvalid(t *testing.T) {
	t.Parallel()
	okIdents := `[{"id":"device-a","role":"device","fingerprint":"` + fpA + `"},{"id":"gcs-a","role":"gcs","fingerprint":"` + fpB + `"}]`
	okGrants := `[{"device":"device-a","gcs":"gcs-a","mode":"full-duplex"}]`
	cases := []string{
		`{`,
		`{"event_type":"identity.created","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[],"grants":[]}`,
		`{"event_type":"router.policy.published","revision":0,"published_at":"2026-10-27T10:00:00Z","identities":[],"grants":[]}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"not-a-time","identities":[],"grants":[]}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[],"grants":[],"extra":1}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[{"id":"d","role":"router","fingerprint":"` + fpA + `"}],"grants":[]}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":` + okIdents + `,"grants":[{"device":"device-a","gcs":"gcs-a","mode":"half"}]}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":` + okIdents + `,"grants":[{"device":"gcs-a","gcs":"device-a","mode":"full-duplex"}]}`,
	}
	for i, raw := range cases {
		if _, err := policy.ParseMessage([]byte(raw)); !errors.Is(err, policy.ErrInvalidSnapshot) {
			t.Fatalf("case %d err=%v", i, err)
		}
	}
	if _, err := policy.ParseMessage(validBody(1, `[]`, `[]`)); err != nil {
		t.Fatal(err)
	}
	if _, err := policy.ParseMessage(validBody(1, okIdents, okGrants)); err != nil {
		t.Fatal(err)
	}
}

func TestPersist_RevisionRules(t *testing.T) {
	t.Parallel()
	store := &policy.MemoryStore{}
	first := validBody(2, `[]`, `[]`)
	pub, dec, err := policy.Accept(t.Context(), store, first)
	if err != nil || dec != policy.DecisionApplied || pub.Revision != 2 {
		t.Fatalf("first dec=%d err=%v", dec, err)
	}
	_, dec, err = policy.Accept(t.Context(), store, first)
	if err != nil || dec != policy.DecisionUnchanged {
		t.Fatalf("same hash dec=%d err=%v", dec, err)
	}
	conflict := validBody(2, `[{"id":"device-a","role":"device","fingerprint":"`+fpA+`"}]`, `[]`)
	_, _, err = policy.Accept(t.Context(), store, conflict)
	if !errors.Is(err, policy.ErrRevisionConflict) {
		t.Fatalf("conflict err=%v", err)
	}
	_, dec, err = policy.Accept(t.Context(), store, validBody(1, `[]`, `[]`))
	if err != nil || dec != policy.DecisionIgnoredOlder {
		t.Fatalf("older dec=%d err=%v", dec, err)
	}
	_, dec, err = policy.Accept(t.Context(), store, validBody(3, `[]`, `[]`))
	if err != nil || dec != policy.DecisionApplied {
		t.Fatalf("newer dec=%d err=%v", dec, err)
	}
	row, ok, err := store.Load(t.Context())
	if err != nil || !ok || row.Revision != 3 {
		t.Fatalf("stored rev=%d ok=%t err=%v", row.Revision, ok, err)
	}
}
