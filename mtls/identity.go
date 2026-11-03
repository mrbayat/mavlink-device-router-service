package mtls

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	RoleDMLink = "dm_link"
	RoleGCS    = "gcs"
)

var (
	ErrInvalidIdentities = errors.New("mtls: invalid identities file")
)

// Identity is one allowed connection, keyed by certificate fingerprint.
type Identity struct {
	ID          string `yaml:"id"`
	Role        string `yaml:"role"`
	Fingerprint string `yaml:"fingerprint"`
}

type identityFile struct {
	Identities []Identity `yaml:"identities"`
}

// Table maps lowercase hex SHA-256 fingerprints to identities.
type Table map[string]Identity

// LoadIdentities reads and validates a YAML identity file.
func LoadIdentities(path string) (Table, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseIdentities(raw)
}

// ParseIdentities validates the identities YAML document.
func ParseIdentities(raw []byte) (Table, error) {
	var doc identityFile
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidIdentities, err)
	}
	out := make(Table, len(doc.Identities))
	seenID := make(map[string]struct{}, len(doc.Identities))
	for _, rec := range doc.Identities {
		if rec.ID == "" || (rec.Role != RoleDMLink && rec.Role != RoleGCS) {
			return nil, ErrInvalidIdentities
		}
		fp, err := normalizeFingerprint(rec.Fingerprint)
		if err != nil {
			return nil, ErrInvalidIdentities
		}
		if _, dup := seenID[rec.ID]; dup {
			return nil, ErrInvalidIdentities
		}
		if _, dup := out[fp]; dup {
			return nil, ErrInvalidIdentities
		}
		seenID[rec.ID] = struct{}{}
		rec.Fingerprint = fp
		out[fp] = rec
	}
	return out, nil
}

// Fingerprint is lowercase hex SHA-256 of cert.Raw, with no colons.
func Fingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:])
}

func normalizeFingerprint(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != sha256.Size {
		return "", ErrInvalidIdentities
	}
	return s, nil
}
