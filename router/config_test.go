package router

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadRejectsInvalidFiles(t *testing.T) {
	okIdent := `
identities:
  - id: device-a
    role: device
    fingerprint: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  - id: gcs-a
    role: gcs
    fingerprint: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
`
	settings := `
listen: 127.0.0.1:5760
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
`
	policy := okIdent + `
grants:
  - device: device-a
    gcs: gcs-a
    mode: full-duplex
`
	if _, err := parseSettings([]byte(settings)); err != nil {
		t.Fatal(err)
	}
	if _, err := parsePolicy([]byte(policy)); err != nil {
		t.Fatal(err)
	}

	combined := settings + policy
	if _, err := parseSettings([]byte(combined)); err == nil {
		t.Fatal("combined file accepted as settings")
	}
	if _, err := parsePolicy([]byte(combined)); err == nil {
		t.Fatal("combined file accepted as policy")
	}

	for i, raw := range []string{
		`{`,
		strings.Replace(settings, "listen: 127.0.0.1:5760", "listen: \"\"", 1),
		strings.Replace(settings, "ca_file: ca.pem", "ca_file: \"\"", 1),
	} {
		if _, err := parseSettings([]byte(raw)); err == nil {
			t.Fatalf("settings case %d accepted", i)
		}
	}
	for i, raw := range []string{
		strings.Replace(policy, "  - id: device-a", "  - id: \"\"", 1),
		strings.Replace(policy, "    role: device", "    role: router", 1),
		strings.Replace(policy, "mode: full-duplex", "mode: read-only", 1),
		strings.Replace(policy, "device: device-a", "device: missing", 1),
		strings.Replace(policy, "gcs: gcs-a", "gcs: device-a", 1),
	} {
		if _, err := parsePolicy([]byte(raw)); err == nil {
			t.Fatalf("policy case %d accepted", i)
		}
	}

	dir := t.TempDir()
	if _, err := LoadSettings(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Fatal("missing settings accepted")
	}
	if _, err := LoadPolicy(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Fatal("missing policy accepted")
	}

	zero := okIdent + "grants: []\n"
	f, err := parsePolicy([]byte(zero))
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Grants) != 0 {
		t.Fatal("zero grants should be valid")
	}
}

func TestLoadResolvesRelativeCertPaths(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "router.yaml")
	raw := `
listen: 127.0.0.1:0
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
`
	if err := os.WriteFile(path, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := LoadSettings(path)
	if err != nil {
		t.Fatal(err)
	}
	if f.CAFile != filepath.Join(dir, "ca.pem") {
		t.Fatalf("ca_file = %s", f.CAFile)
	}
}
