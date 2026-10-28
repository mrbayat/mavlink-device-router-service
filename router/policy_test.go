package router

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"strings"
	"testing"

	"mavlink-device-router-service/internal/policy"
)

func TestLogPolicySnapshot(t *testing.T) {
	t.Parallel()
	var log bytes.Buffer
	logPolicySnapshot(&log, "postgres", 3, policy.Snapshot{
		Identities: []policy.Identity{{
			ID: "device-a", Role: "device", Fingerprint: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		}},
		Grants: []policy.Grant{{Device: "device-a", GCS: "gcs-a", Mode: "full-duplex"}},
	})
	got := log.String()
	for _, want := range []string{
		"event=policy_snapshot source=postgres revision=3 identities=1 grants=1",
		"event=policy_identity id=device-a role=device fingerprint=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"event=policy_grant device=device-a gcs=gcs-a mode=full-duplex",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in log=%q", want, got)
		}
	}
}

func TestApplyPublished_OnlyAfterPersist(t *testing.T) {
	t.Parallel()
	body := []byte(`{"event_type":"router.policy.published","revision":4,"published_at":"2026-10-27T10:00:00Z","identities":[],"grants":[]}`)
	failing := &policy.MemoryStore{Fail: errors.New("commit failed")}
	r := New(tls.Certificate{}, x509.NewCertPool())
	if err := ApplyPublished(t.Context(), r, failing, body); err == nil {
		t.Fatal("expected persist error")
	}
	if r.policy != nil {
		t.Fatal("memory changed after failed persist")
	}

	store := &policy.MemoryStore{}
	if err := ApplyPublished(t.Context(), r, store, body); err != nil {
		t.Fatal(err)
	}
	if r.policy == nil {
		t.Fatal("newer revision must Apply after persist")
	}
	if err := ApplyPublished(t.Context(), r, store, body); err != nil {
		t.Fatal(err)
	}
	first := r.policy
	if err := ApplyPublished(t.Context(), r, store, body); err != nil {
		t.Fatal(err)
	}
	if r.policy != first {
		t.Fatal("duplicate revision must not replace memory")
	}
}

func TestApplyKafkaPolicy_SkipsPoisonAndAppliesValid(t *testing.T) {
	t.Parallel()
	r := New(tls.Certificate{}, x509.NewCertPool())
	store := &policy.MemoryStore{}
	var log bytes.Buffer

	if err := applyKafkaPolicy(t.Context(), r, store, &log, []byte(`{`)); err != nil {
		t.Fatal(err)
	}
	if r.policy != nil {
		t.Fatal("poison applied")
	}
	if !strings.Contains(log.String(), "rejected") {
		t.Fatalf("log=%q", log.String())
	}

	body := []byte(`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[{"id":"device-a","role":"device","fingerprint":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},{"id":"gcs-a","role":"gcs","fingerprint":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}],"grants":[{"device":"device-a","gcs":"gcs-a","mode":"full-duplex"}]}`)
	log.Reset()
	if err := applyKafkaPolicy(t.Context(), r, store, &log, body); err != nil {
		t.Fatal(err)
	}
	if r.policy == nil {
		t.Fatal("valid message must Apply")
	}
	got := log.String()
	for _, want := range []string{
		"revision=1",
		"decision=applied",
		"event=policy_snapshot source=kafka revision=1 identities=2 grants=1",
		"event=policy_identity id=device-a role=device",
		"event=policy_identity id=gcs-a role=gcs",
		"event=policy_grant device=device-a gcs=gcs-a mode=full-duplex",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in log=%q", want, got)
		}
	}

	failing := &policy.MemoryStore{Fail: errors.New("db down")}
	if err := applyKafkaPolicy(t.Context(), r, failing, nil, body); err == nil {
		t.Fatal("transient error must surface")
	}
}
