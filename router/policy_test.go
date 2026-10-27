package router

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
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
