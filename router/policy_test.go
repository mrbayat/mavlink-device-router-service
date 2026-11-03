package router

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"strings"
	"testing"

	"mavlink-device-router-service/internal/policy"
	"mavlink-device-router-service/mtls"
)

func TestLogPolicySnapshot(t *testing.T) {
	t.Parallel()
	var log bytes.Buffer
	logPolicySnapshot(&log, "postgres", 3, policy.Snapshot{
		RouterConfig: policy.RouterConfig{
			DMLink: []policy.Endpoint{{
				ID: "device-a", Fingerprint: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			}},
			GCSController: []policy.Endpoint{},
			Connections:   []policy.Connection{{DMLink: "device-a", GCS: "gcs-a", Mode: "full-duplex"}},
		},
	})
	got := log.String()
	for _, want := range []string{
		"event=policy_snapshot source=postgres revision=3 dm_link=1 gcs_controller=0 connections=1",
		"event=policy_dm_link id=device-a fingerprint=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"event=policy_connection dm_link=device-a gcs=gcs-a mode=full-duplex",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in log=%q", want, got)
		}
	}
}

func TestFileFromSnapshot_MapsRolesAndGrants(t *testing.T) {
	t.Parallel()
	fpA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	fpB := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	file := fileFromSnapshot(policy.Snapshot{
		RouterConfig: policy.RouterConfig{
			DMLink:        []policy.Endpoint{{ID: "device-a", Fingerprint: fpA}},
			GCSController: []policy.Endpoint{{ID: "gcs-a", Fingerprint: fpB}},
			Connections:   []policy.Connection{{DMLink: "device-a", GCS: "gcs-a", Mode: "full-duplex"}},
		},
	})
	if got := file.Idents[fpA]; got.Role != mtls.RoleDMLink || got.ID != "device-a" {
		t.Fatalf("dm_link identity=%+v", got)
	}
	if got := file.Idents[fpB]; got.Role != mtls.RoleGCS || got.ID != "gcs-a" {
		t.Fatalf("gcs identity=%+v", got)
	}
	if !file.hasGrant("device-a", "gcs-a") {
		t.Fatal("connection not mapped to grant")
	}
	if file.hasGrant("gcs-a", "device-a") {
		t.Fatal("reversed pair must not be granted")
	}
}

func TestApplyPublished_OnlyAfterPersist(t *testing.T) {
	t.Parallel()
	body := []byte(`{"event_type":"router.policy.published","revision":4,"published_at":"2026-10-27T10:00:00Z","router_config":{"dm_link":[],"gcs_controller":[],"connections":[]}}`)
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

	legacy := []byte(`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","identities":[],"grants":[]}`)
	log.Reset()
	if err := applyKafkaPolicy(t.Context(), r, store, &log, legacy); err != nil {
		t.Fatal(err)
	}
	if r.policy != nil {
		t.Fatal("legacy identities/grants must not Apply")
	}

	body := []byte(`{"event_type":"router.policy.published","revision":1,"published_at":"2026-10-27T10:00:00Z","router_config":{"dm_link":[{"id":"device-a","fingerprint":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}],"gcs_controller":[{"id":"gcs-a","fingerprint":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}],"connections":[{"dm_link":"device-a","gcs":"gcs-a","mode":"full-duplex"}]}}`)
	log.Reset()
	if err := applyKafkaPolicy(t.Context(), r, store, &log, body); err != nil {
		t.Fatal(err)
	}
	if r.policy == nil {
		t.Fatal("valid message must Apply")
	}
	if !r.policy.hasGrant("device-a", "gcs-a") {
		t.Fatal("applied policy missing connection grant")
	}
	got := log.String()
	for _, want := range []string{
		"revision=1",
		"decision=applied",
		"event=policy_snapshot source=kafka revision=1 dm_link=1 gcs_controller=1 connections=1",
		"event=policy_dm_link id=device-a",
		"event=policy_gcs_controller id=gcs-a",
		"event=policy_connection dm_link=device-a gcs=gcs-a mode=full-duplex",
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
