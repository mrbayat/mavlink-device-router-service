package router

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"

	"mavlink-device-router-service/mtls"
)

const modeFullDuplex = "full-duplex"

// ErrInvalidConfig is a settings or policy file that cannot be applied.
var ErrInvalidConfig = errors.New("router: invalid config")

type rawSettings struct {
	Listen     string `yaml:"listen"`
	ServerName string `yaml:"server_name"`
	CAFile     string `yaml:"ca_file"`
	CertFile   string `yaml:"cert_file"`
	KeyFile    string `yaml:"key_file"`
}

type rawPolicy struct {
	Grants []rawGrant `yaml:"grants"`
}

type rawGrant struct {
	Device string `yaml:"device"`
	GCS    string `yaml:"gcs"`
	Mode   string `yaml:"mode"`
}

type grantKey struct {
	Device string
	GCS    string
}

// Settings is the process listen address and TLS material paths.
type Settings struct {
	Path       string
	Listen     string
	ServerName string
	CAFile     string
	CertFile   string
	KeyFile    string
}

// File is a validated policy: identities and grants only.
type File struct {
	Path   string
	Idents mtls.Table
	ByID   map[string]mtls.Identity
	Grants map[grantKey]struct{}
}

func (f *File) hasGrant(deviceID, gcsID string) bool {
	if f == nil {
		return false
	}
	_, ok := f.Grants[grantKey{Device: deviceID, GCS: gcsID}]
	return ok
}

// LoadSettings reads the process YAML. Relative cert paths resolve against this file.
func LoadSettings(path string) (*Settings, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s, err := parseSettings(raw)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(path)
	s.Path = path
	s.CAFile = resolve(dir, s.CAFile)
	s.CertFile = resolve(dir, s.CertFile)
	s.KeyFile = resolve(dir, s.KeyFile)
	return s, nil
}

// LoadPolicy reads the identities and grants YAML.
func LoadPolicy(path string) (*File, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	f, err := parsePolicy(raw)
	if err != nil {
		return nil, err
	}
	f.Path = path
	return f, nil
}

func parseSettings(raw []byte) (*Settings, error) {
	if err := rejectKeys(raw, "identities", "grants"); err != nil {
		return nil, err
	}
	var doc rawSettings
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if doc.Listen == "" || doc.CAFile == "" || doc.CertFile == "" || doc.KeyFile == "" {
		return nil, ErrInvalidConfig
	}
	return &Settings{
		Listen:     doc.Listen,
		ServerName: doc.ServerName,
		CAFile:     doc.CAFile,
		CertFile:   doc.CertFile,
		KeyFile:    doc.KeyFile,
	}, nil
}

func parsePolicy(raw []byte) (*File, error) {
	if err := rejectKeys(raw, "listen", "server_name", "ca_file", "cert_file", "key_file"); err != nil {
		return nil, err
	}
	var doc rawPolicy
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	table, err := mtls.ParseIdentities(raw)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	byID := make(map[string]mtls.Identity, len(table))
	for _, id := range table {
		byID[id.ID] = id
	}
	grants := make(map[grantKey]struct{}, len(doc.Grants))
	for _, g := range doc.Grants {
		if !validGrant(g, byID) {
			return nil, ErrInvalidConfig
		}
		grants[grantKey{Device: g.Device, GCS: g.GCS}] = struct{}{}
	}
	return &File{
		Idents: table,
		ByID:   byID,
		Grants: grants,
	}, nil
}

func validGrant(g rawGrant, byID map[string]mtls.Identity) bool {
	if g.Mode != modeFullDuplex {
		return false
	}
	dev, okDev := byID[g.Device]
	gcs, okGCS := byID[g.GCS]
	return okDev && okGCS && dev.Role == mtls.RoleDevice && gcs.Role == mtls.RoleGCS
}

func rejectKeys(raw []byte, names ...string) error {
	var n yaml.Node
	if err := yaml.Unmarshal(raw, &n); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if n.Kind == yaml.DocumentNode {
		if len(n.Content) == 0 {
			return ErrInvalidConfig
		}
		n = *n.Content[0]
	}
	if n.Kind != yaml.MappingNode {
		return ErrInvalidConfig
	}
	forbidden := make(map[string]struct{}, len(names))
	for _, name := range names {
		forbidden[name] = struct{}{}
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if _, ok := forbidden[n.Content[i].Value]; ok {
			return ErrInvalidConfig
		}
	}
	return nil
}

func resolve(dir, p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(dir, p)
}
