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

// ErrInvalidConfig is a router settings file that cannot be applied.
var ErrInvalidConfig = errors.New("router: invalid config")

type rawFile struct {
	Listen     string     `yaml:"listen"`
	ServerName string     `yaml:"server_name"`
	CAFile     string     `yaml:"ca_file"`
	CertFile   string     `yaml:"cert_file"`
	KeyFile    string     `yaml:"key_file"`
	Grants     []rawGrant `yaml:"grants"`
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

// File is a validated router configuration.
type File struct {
	Path       string
	Listen     string
	ServerName string
	CAFile     string
	CertFile   string
	KeyFile    string
	Idents     mtls.Table
	ByID       map[string]mtls.Identity
	Grants     map[grantKey]struct{}
}

func (f *File) hasGrant(deviceID, gcsID string) bool {
	if f == nil {
		return false
	}
	_, ok := f.Grants[grantKey{Device: deviceID, GCS: gcsID}]
	return ok
}

// Load reads and validates a router YAML file.
func Load(path string) (*File, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	f, err := parse(raw)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(path)
	f.Path = path
	f.CAFile = resolve(dir, f.CAFile)
	f.CertFile = resolve(dir, f.CertFile)
	f.KeyFile = resolve(dir, f.KeyFile)
	return f, nil
}

func parse(raw []byte) (*File, error) {
	var doc rawFile
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if doc.Listen == "" || doc.CAFile == "" || doc.CertFile == "" || doc.KeyFile == "" {
		return nil, ErrInvalidConfig
	}
	// ParseIdentities only reads the identities key; extra router fields are ignored.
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
		if g.Mode != modeFullDuplex {
			return nil, ErrInvalidConfig
		}
		dev, okDev := byID[g.Device]
		gcs, okGCS := byID[g.GCS]
		if !okDev || !okGCS || dev.Role != mtls.RoleDevice || gcs.Role != mtls.RoleGCS {
			return nil, ErrInvalidConfig
		}
		grants[grantKey{Device: g.Device, GCS: g.GCS}] = struct{}{}
	}
	return &File{
		Listen:     doc.Listen,
		ServerName: doc.ServerName,
		CAFile:     doc.CAFile,
		CertFile:   doc.CertFile,
		KeyFile:    doc.KeyFile,
		Idents:     table,
		ByID:       byID,
		Grants:     grants,
	}, nil
}

func resolve(dir, p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(dir, p)
}
