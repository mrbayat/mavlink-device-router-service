package router

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadRejectsInvalidFiles(t *testing.T) {
	dir := t.TempDir()
	okIdent := `
identities:
  - id: device-a
    role: device
    fingerprint: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  - id: gcs-a
    role: gcs
    fingerprint: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
`
	base := `
listen: 127.0.0.1:5760
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
` + okIdent + `
grants:
  - device: device-a
    gcs: gcs-a
    mode: full-duplex
`
	if _, err := parse([]byte(base)); err != nil {
		t.Fatal(err)
	}

	cases := []string{
		`{`,
		strings.Replace(base, "listen: 127.0.0.1:5760", "listen: \"\"", 1),
		strings.Replace(base, "ca_file: ca.pem", "ca_file: \"\"", 1),
		strings.Replace(base, "  - id: device-a", "  - id: \"\"", 1),
		strings.Replace(base, "    role: device", "    role: router", 1),
		strings.Replace(base, "mode: full-duplex", "mode: read-only", 1),
		strings.Replace(base, "device: device-a", "device: missing", 1),
		strings.Replace(base, "gcs: gcs-a", "gcs: device-a", 1),
	}
	for i, raw := range cases {
		if _, err := parse([]byte(raw)); err == nil {
			t.Fatalf("case %d accepted", i)
		}
	}

	path := filepath.Join(dir, "missing.yaml")
	if _, err := Load(path); err == nil {
		t.Fatal("missing file accepted")
	}

	zeroGrants := `
listen: 127.0.0.1:0
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
` + okIdent + `
grants: []
`
	f, err := parse([]byte(zeroGrants))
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
identities: []
grants: []
`
	if err := os.WriteFile(path, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if f.CAFile != filepath.Join(dir, "ca.pem") {
		t.Fatalf("ca_file = %s", f.CAFile)
	}
}
