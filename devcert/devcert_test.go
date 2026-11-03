package devcert

import (
	"bytes"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunClientDoesNotCopyKeyToServerOrCA(t *testing.T) {
	caDir := t.TempDir()
	srvDir := t.TempDir()
	cliDir := t.TempDir()
	var stdout bytes.Buffer
	if code := Run([]string{"init-ca", "--out", caDir}, &stdout, io.Discard); code != 0 {
		t.Fatal("init-ca")
	}
	if code := Run([]string{"server", "--ca", caDir, "--dns", "router.local", "--out", srvDir}, &stdout, io.Discard); code != 0 {
		t.Fatal("server")
	}
	if code := Run([]string{"client", "--ca", caDir, "--id", "device-a", "--role", "dm_link", "--out", cliDir}, &stdout, io.Discard); code != 0 {
		t.Fatal("client")
	}
	fp := strings.TrimSpace(stdout.String())
	if len(fp) != 64 {
		t.Fatalf("fingerprint %q", fp)
	}
	if _, err := hex.DecodeString(fp); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(srvDir, clientKeyFile)); !os.IsNotExist(err) {
		t.Fatal("client.key copied into server dir")
	}
	if _, err := os.Stat(filepath.Join(caDir, clientKeyFile)); !os.IsNotExist(err) {
		t.Fatal("client.key copied into CA dir")
	}
	keyPath := filepath.Join(cliDir, clientKeyFile)
	st, err := os.Stat(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("client.key perm %v, want 0600", st.Mode().Perm())
	}
	for _, p := range []string{
		filepath.Join(caDir, caKeyFile),
		filepath.Join(srvDir, serverKeyFile),
	} {
		st, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != 0o600 {
			t.Fatalf("%s perm %v, want 0600", p, st.Mode().Perm())
		}
	}
	raw, err := os.ReadFile(filepath.Join(cliDir, clientCertFile))
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if Fingerprint(cert) != fp {
		t.Fatal("printed fingerprint does not match cert.Raw")
	}
}

func TestServerDNSInSAN(t *testing.T) {
	caDir := t.TempDir()
	srvDir := t.TempDir()
	ca, err := InitCA(caDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := ca.IssueServer(srvDir, "router.local", LeafValidity()); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(srvDir, serverCertFile))
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := cert.VerifyHostname("router.local"); err != nil {
		t.Fatal(err)
	}
}

func TestExpiredClientCert(t *testing.T) {
	ca, err := InitCA(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	if _, err := ca.IssueClient(out, "old", RoleDMLink, ExpiredValidity()); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(out, clientCertFile))
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if !time.Now().After(cert.NotAfter) {
		t.Fatal("certificate is not expired")
	}
}

func TestClientRoleValidation(t *testing.T) {
	ca, err := InitCA(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ca.IssueClient(t.TempDir(), "x", "router", LeafValidity()); err != ErrInvalidRole {
		t.Fatalf("err = %v", err)
	}
}
