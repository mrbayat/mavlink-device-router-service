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

	body := []byte(`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[],"grants":[]}`)
	log.Reset()
	if err := applyKafkaPolicy(t.Context(), r, store, &log, body); err != nil {
		t.Fatal(err)
	}
	if r.policy == nil {
		t.Fatal("valid message must Apply")
	}
	if !strings.Contains(log.String(), "revision=1") || !strings.Contains(log.String(), "decision=applied") {
		t.Fatalf("log=%q", log.String())
	}

	failing := &policy.MemoryStore{Fail: errors.New("db down")}
	if err := applyKafkaPolicy(t.Context(), r, failing, nil, body); err == nil {
		t.Fatal("transient error must surface")
	}
}
