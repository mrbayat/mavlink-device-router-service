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

func validBody(rev int64, dmLink, gcs, connections string) []byte {
	return []byte(`{
  "event_type": "router.policy.published",
  "revision": ` + strconv.FormatInt(rev, 10) + `,
  "published_at": "2026-10-27T10:00:00Z",
  "router_config": {
    "dm_link": ` + dmLink + `,
    "gcs_controller": ` + gcs + `,
    "connections": ` + connections + `
  }
}`)
}

func TestHash_OrderIndependent(t *testing.T) {
	t.Parallel()
	dmUnordered := `[{"id":"device-b","fingerprint":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"},{"id":"device-a","fingerprint":"` + fpA + `"}]`
	dmOrdered := `[{"id":"device-a","fingerprint":"` + fpA + `"},{"id":"device-b","fingerprint":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"}]`
	gcs := `[{"id":"gcs-a","fingerprint":"` + fpB + `"}]`
	connsUnordered := `[{"dm_link":"device-b","gcs":"gcs-a","mode":"full-duplex"},{"dm_link":"device-a","gcs":"gcs-a","mode":"full-duplex"}]`
	connsOrdered := `[{"dm_link":"device-a","gcs":"gcs-a","mode":"full-duplex"},{"dm_link":"device-b","gcs":"gcs-a","mode":"full-duplex"}]`
	a, err := policy.ParseMessage(validBody(1, dmUnordered, gcs, connsUnordered))
	if err != nil {
		t.Fatal(err)
	}
	b, err := policy.ParseMessage(validBody(1, dmOrdered, gcs, connsOrdered))
	if err != nil {
		t.Fatal(err)
	}
	if a.Hash == "" || a.Hash != b.Hash {
		t.Fatalf("hash %q vs %q", a.Hash, b.Hash)
	}
}

func TestParseMessage_RejectsInvalid(t *testing.T) {
	t.Parallel()
	okDM := `[{"id":"device-a","fingerprint":"` + fpA + `"}]`
	okGCS := `[{"id":"gcs-a","fingerprint":"` + fpB + `"}]`
	okConns := `[{"dm_link":"device-a","gcs":"gcs-a","mode":"full-duplex"}]`
	emptyCfg := `{"dm_link":[],"gcs_controller":[],"connections":[]}`
	cases := []string{
		`{`,
		`{"event_type":"identity.created","revision":1,"published_at":"2026-10-27T10:00:00Z","router_config":` + emptyCfg + `}`,
		`{"event_type":"router.policy.published","revision":0,"published_at":"2026-10-27T10:00:00Z","router_config":` + emptyCfg + `}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"not-a-time","router_config":` + emptyCfg + `}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","router_config":` + emptyCfg + `,"extra":1}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","router_config":{"dm_link":[{"id":"d","fingerprint":"zzzz"}],"gcs_controller":[],"connections":[]}}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","router_config":{"dm_link":` + okDM + `,"gcs_controller":` + okGCS + `,"connections":[{"dm_link":"device-a","gcs":"gcs-a","mode":"half"}]}}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","router_config":{"dm_link":` + okDM + `,"gcs_controller":` + okGCS + `,"connections":[{"dm_link":"gcs-a","gcs":"device-a","mode":"full-duplex"}]}}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","router_config":{"dm_link":` + okDM + `,"gcs_controller":` + okGCS + `,"connections":[{"dm_link":"missing","gcs":"gcs-a","mode":"full-duplex"}]}}`,
		// Legacy identities/grants Kafka payload must be rejected.
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[],"grants":[]}`,
		`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[{"id":"device-a","role":"device","fingerprint":"` + fpA + `"}],"grants":[]}`,
	}
	for i, raw := range cases {
		if _, err := policy.ParseMessage([]byte(raw)); !errors.Is(err, policy.ErrInvalidSnapshot) {
			t.Fatalf("case %d err=%v", i, err)
		}
	}
	if _, err := policy.ParseMessage(validBody(1, `[]`, `[]`, `[]`)); err != nil {
		t.Fatal(err)
	}
	if _, err := policy.ParseMessage(validBody(1, okDM, okGCS, okConns)); err != nil {
		t.Fatal(err)
	}
}

func TestParseSnapshot_RejectsLegacy(t *testing.T) {
	t.Parallel()
	if _, err := policy.ParseSnapshot([]byte(`{"identities":[],"grants":[]}`)); !errors.Is(err, policy.ErrInvalidSnapshot) {
		t.Fatalf("legacy snapshot err=%v", err)
	}
	got, err := policy.ParseSnapshot([]byte(`{"router_config":{"dm_link":[],"gcs_controller":[],"connections":[]}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got.RouterConfig.DMLink == nil || got.RouterConfig.GCSController == nil || got.RouterConfig.Connections == nil {
		t.Fatalf("nil arrays after normalize: %+v", got.RouterConfig)
	}
}

func TestPersist_RevisionRules(t *testing.T) {
	t.Parallel()
	store := &policy.MemoryStore{}
	first := validBody(2, `[]`, `[]`, `[]`)
	pub, dec, err := policy.Accept(t.Context(), store, first)
	if err != nil || dec != policy.DecisionApplied || pub.Revision != 2 {
		t.Fatalf("first dec=%d err=%v", dec, err)
	}
	_, dec, err = policy.Accept(t.Context(), store, first)
	if err != nil || dec != policy.DecisionUnchanged {
		t.Fatalf("same hash dec=%d err=%v", dec, err)
	}
	conflict := validBody(2, `[{"id":"device-a","fingerprint":"`+fpA+`"}]`, `[]`, `[]`)
	_, _, err = policy.Accept(t.Context(), store, conflict)
	if !errors.Is(err, policy.ErrRevisionConflict) {
		t.Fatalf("conflict err=%v", err)
	}
	_, dec, err = policy.Accept(t.Context(), store, validBody(1, `[]`, `[]`, `[]`))
	if err != nil || dec != policy.DecisionIgnoredOlder {
		t.Fatalf("older dec=%d err=%v", dec, err)
	}
	_, dec, err = policy.Accept(t.Context(), store, validBody(3, `[]`, `[]`, `[]`))
	if err != nil || dec != policy.DecisionApplied {
		t.Fatalf("newer dec=%d err=%v", dec, err)
	}
	row, ok, err := store.Load(t.Context())
	if err != nil || !ok || row.Revision != 3 {
		t.Fatalf("stored rev=%d ok=%t err=%v", row.Revision, ok, err)
	}
}
