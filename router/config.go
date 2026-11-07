package router

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"mavlink-device-router-service/mtls"
)

const modeFullDuplex = "full-duplex"

// ErrInvalidConfig is a settings, identities, or grants file that cannot be applied.
var ErrInvalidConfig = errors.New("router: invalid config")

type rawSettings struct {
	Environment string       `yaml:"environment"`
	Listen      string       `yaml:"listen"`
	ServerName  string       `yaml:"server_name"`
	CAFile      string       `yaml:"ca_file"`
	CertFile    string       `yaml:"cert_file"`
	KeyFile     string       `yaml:"key_file"`
	Kafka       *rawKafka    `yaml:"kafka"`
	Postgres    *rawPostgres `yaml:"postgres"`
	Redis       *rawRedis    `yaml:"redis"`
}

type rawKafka struct {
	Enabled       bool   `yaml:"enabled"`
	DialTimeout   string `yaml:"dial_timeout"`
	PolicyTopic   string `yaml:"policy_topic"`
	PresenceTopic string `yaml:"presence_topic"`
	GroupID       string `yaml:"group_id"`
}

type rawPostgres struct {
	Enabled           bool   `yaml:"enabled"`
	Database          string `yaml:"database"`
	SSLMode           string `yaml:"sslmode"`
	MaxConns          int    `yaml:"max_conns"`
	MinConns          int    `yaml:"min_conns"`
	MaxConnLifetime   string `yaml:"max_conn_lifetime"`
	MaxConnIdleTime   string `yaml:"max_conn_idle_time"`
	HealthCheckPeriod string `yaml:"health_check_period"`
	ConnectTimeout    string `yaml:"connect_timeout"`
	ApplicationName   string `yaml:"application_name"`
}

type rawRedis struct {
	Enabled      bool          `yaml:"enabled"`
	DialTimeout  string        `yaml:"dial_timeout"`
	ReadTimeout  string        `yaml:"read_timeout"`
	WriteTimeout string        `yaml:"write_timeout"`
	PoolSize     int           `yaml:"pool_size"`
	MaxRetries   int           `yaml:"max_retries"`
	Keys         *rawRedisKeys `yaml:"keys"`
}

type rawRedisKeys struct {
	PresenceSessionPrefix string `yaml:"presence_session_prefix"`
	PresenceRouterPrefix  string `yaml:"presence_router_prefix"`
}

type rawGrants struct {
	Grants []rawGrant `yaml:"grants"`
}

type rawGrant struct {
	DMLink string `yaml:"dm_link"`
	GCS    string `yaml:"gcs"`
	Mode   string `yaml:"mode"`
}

type grantKey struct {
	DMLink string
	GCS    string
}

// Settings is the process listen address and TLS material paths.
type Settings struct {
	Path        string
	Environment string
	Listen      string
	ServerName  string
	CAFile      string
	CertFile    string
	KeyFile     string
	Kafka       KafkaSettings
	Postgres    PostgresSettings
	Redis       RedisSettings
}

// RedisSettings is pool and timeout tuning. Address and password come from the environment.
type RedisSettings struct {
	Enabled               bool
	Host                  string
	Port                  string
	DB                    int
	Password              string
	DialTimeout           time.Duration
	ReadTimeout           time.Duration
	WriteTimeout          time.Duration
	PoolSize              int
	MaxRetries            int
	PresenceSessionPrefix string
	PresenceRouterPrefix  string
}

// PostgresSettings is the Router's own pool. Secrets come from the environment.
type PostgresSettings struct {
	Enabled           bool
	Host              string
	Port              string
	User              string
	Password          string
	Database          string
	SSLMode           string
	MaxConns          int
	MinConns          int
	MaxConnLifetime   time.Duration
	MaxConnIdleTime   time.Duration
	HealthCheckPeriod time.Duration
	ConnectTimeout    time.Duration
	ApplicationName   string
}

// KafkaSettings is broker reachability, the policy consumer, and presence publish. Secrets come from the environment.
type KafkaSettings struct {
	Enabled       bool
	DialTimeout   time.Duration
	Brokers       []string
	Username      string
	Password      string
	PolicyTopic   string
	PresenceTopic string
	GroupID       string
}

// File is the in-memory policy: identities plus grants from the same reload.
type File struct {
	Idents mtls.Table
	ByID   map[string]mtls.Identity
	Grants map[grantKey]struct{}
}

func (f *File) hasGrant(dmLinkID, gcsID string) bool {
	if f == nil {
		return false
	}
	_, ok := f.Grants[grantKey{DMLink: dmLinkID, GCS: gcsID}]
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

// LoadIdentities reads the identities YAML.
func LoadIdentities(path string) (mtls.Table, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseIdentities(raw)
}

// LoadGrants reads the grants YAML against identities from the same load.
func LoadGrants(path string, byID map[string]mtls.Identity) (map[grantKey]struct{}, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseGrants(raw, byID)
}

// LoadFiles reads identities then grants and returns one policy. It does not Apply.
func LoadFiles(identitiesPath, grantsPath string) (*File, error) {
	table, err := LoadIdentities(identitiesPath)
	if err != nil {
		return nil, err
	}
	ids := identitiesByID(table)
	grants, err := LoadGrants(grantsPath, ids)
	if err != nil {
		return nil, err
	}
	return &File{Idents: table, ByID: ids, Grants: grants}, nil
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
	kafka, err := parseKafka(doc.Kafka)
	if err != nil {
		return nil, err
	}
	pg, err := parsePostgres(doc.Postgres)
	if err != nil {
		return nil, err
	}
	rd, err := parseRedis(doc.Redis)
	if err != nil {
		return nil, err
	}
	return &Settings{
		Environment: doc.Environment,
		Listen:      doc.Listen,
		ServerName:  doc.ServerName,
		CAFile:      doc.CAFile,
		CertFile:    doc.CertFile,
		KeyFile:     doc.KeyFile,
		Kafka:       kafka,
		Postgres:    pg,
		Redis:       rd,
	}, nil
}

func parseKafka(raw *rawKafka) (KafkaSettings, error) {
	if raw == nil || !raw.Enabled {
		return KafkaSettings{}, ErrInvalidConfig
	}
	d, err := time.ParseDuration(raw.DialTimeout)
	if err != nil || d <= 0 {
		return KafkaSettings{}, ErrInvalidConfig
	}
	topic := strings.TrimSpace(raw.PolicyTopic)
	presenceTopic := strings.TrimSpace(raw.PresenceTopic)
	groupID := strings.TrimSpace(raw.GroupID)
	if topic == "" || presenceTopic == "" || groupID == "" {
		return KafkaSettings{}, ErrInvalidConfig
	}
	brokers, err := parseBrokers(os.Getenv("KAFKA_BROKERS"))
	if err != nil {
		return KafkaSettings{}, err
	}
	return KafkaSettings{
		Enabled:       true,
		DialTimeout:   d,
		Brokers:       brokers,
		Username:      os.Getenv("KAFKA_USERNAME"),
		Password:      os.Getenv("KAFKA_PASSWORD"),
		PolicyTopic:   topic,
		PresenceTopic: presenceTopic,
		GroupID:       groupID,
	}, nil
}

func parsePostgres(raw *rawPostgres) (PostgresSettings, error) {
	if raw == nil || !raw.Enabled {
		return PostgresSettings{}, ErrInvalidConfig
	}
	lifetime, err := parsePositiveDuration(raw.MaxConnLifetime)
	if err != nil {
		return PostgresSettings{}, err
	}
	idle, err := parsePositiveDuration(raw.MaxConnIdleTime)
	if err != nil {
		return PostgresSettings{}, err
	}
	health, err := parsePositiveDuration(raw.HealthCheckPeriod)
	if err != nil {
		return PostgresSettings{}, err
	}
	connect, err := parsePositiveDuration(raw.ConnectTimeout)
	if err != nil {
		return PostgresSettings{}, err
	}
	if strings.TrimSpace(raw.Database) == "" || strings.TrimSpace(raw.SSLMode) == "" || strings.TrimSpace(raw.ApplicationName) == "" {
		return PostgresSettings{}, ErrInvalidConfig
	}
	if raw.MaxConns < 1 || raw.MinConns < 0 || raw.MinConns > raw.MaxConns {
		return PostgresSettings{}, ErrInvalidConfig
	}
	host := strings.TrimSpace(os.Getenv("POSTGRES_HOST"))
	port := strings.TrimSpace(os.Getenv("POSTGRES_PORT"))
	user := strings.TrimSpace(os.Getenv("POSTGRES_USER"))
	password := os.Getenv("POSTGRES_PASSWORD")
	if host == "" || port == "" || user == "" || password == "" {
		return PostgresSettings{}, ErrInvalidConfig
	}
	return PostgresSettings{
		Enabled:           true,
		Host:              host,
		Port:              port,
		User:              user,
		Password:          password,
		Database:          strings.TrimSpace(raw.Database),
		SSLMode:           strings.TrimSpace(raw.SSLMode),
		MaxConns:          raw.MaxConns,
		MinConns:          raw.MinConns,
		MaxConnLifetime:   lifetime,
		MaxConnIdleTime:   idle,
		HealthCheckPeriod: health,
		ConnectTimeout:    connect,
		ApplicationName:   strings.TrimSpace(raw.ApplicationName),
	}, nil
}

func parseRedis(raw *rawRedis) (RedisSettings, error) {
	if raw == nil || !raw.Enabled {
		return RedisSettings{}, ErrInvalidConfig
	}
	dial, err := parsePositiveDuration(raw.DialTimeout)
	if err != nil {
		return RedisSettings{}, err
	}
	read, err := parsePositiveDuration(raw.ReadTimeout)
	if err != nil {
		return RedisSettings{}, err
	}
	write, err := parsePositiveDuration(raw.WriteTimeout)
	if err != nil {
		return RedisSettings{}, err
	}
	if raw.PoolSize <= 0 || raw.MaxRetries < 0 {
		return RedisSettings{}, ErrInvalidConfig
	}
	host := strings.TrimSpace(os.Getenv("REDIS_HOST"))
	port := strings.TrimSpace(os.Getenv("REDIS_PORT"))
	if host == "" || port == "" {
		return RedisSettings{}, ErrInvalidConfig
	}
	portN, err := strconv.Atoi(port)
	if err != nil || portN < 1 || portN > 65535 {
		return RedisSettings{}, ErrInvalidConfig
	}
	dbRaw := strings.TrimSpace(os.Getenv("REDIS_DB"))
	if dbRaw == "" {
		dbRaw = "0"
	}
	db, err := strconv.Atoi(dbRaw)
	if err != nil || db < 0 {
		return RedisSettings{}, ErrInvalidConfig
	}
	if raw.Keys == nil {
		return RedisSettings{}, ErrInvalidConfig
	}
	sessionPrefix := strings.TrimSpace(raw.Keys.PresenceSessionPrefix)
	routerPrefix := strings.TrimSpace(raw.Keys.PresenceRouterPrefix)
	if sessionPrefix == "" || routerPrefix == "" {
		return RedisSettings{}, ErrInvalidConfig
	}
	return RedisSettings{
		Enabled:               true,
		Host:                  host,
		Port:                  port,
		DB:                    db,
		Password:              os.Getenv("REDIS_PASSWORD"),
		DialTimeout:           dial,
		ReadTimeout:           read,
		WriteTimeout:          write,
		PoolSize:              raw.PoolSize,
		MaxRetries:            raw.MaxRetries,
		PresenceSessionPrefix: sessionPrefix,
		PresenceRouterPrefix:  routerPrefix,
	}, nil
}

func parsePositiveDuration(raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, ErrInvalidConfig
	}
	return d, nil
}

func parseBrokers(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, ErrInvalidConfig
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, ErrInvalidConfig
		}
		out = append(out, p)
	}
	return out, nil
}

func parseIdentities(raw []byte) (mtls.Table, error) {
	if err := rejectProcessKeys(raw, "grants"); err != nil {
		return nil, err
	}
	table, err := mtls.ParseIdentities(raw)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	return table, nil
}

func parseGrants(raw []byte, byID map[string]mtls.Identity) (map[grantKey]struct{}, error) {
	if err := rejectProcessKeys(raw, "identities"); err != nil {
		return nil, err
	}
	var doc rawGrants
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	grants := make(map[grantKey]struct{}, len(doc.Grants))
	for _, g := range doc.Grants {
		if !validGrant(g, byID) {
			return nil, ErrInvalidConfig
		}
		grants[grantKey{DMLink: g.DMLink, GCS: g.GCS}] = struct{}{}
	}
	return grants, nil
}

func identitiesByID(table mtls.Table) map[string]mtls.Identity {
	out := make(map[string]mtls.Identity, len(table))
	for _, id := range table {
		out[id.ID] = id
	}
	return out
}

func validGrant(g rawGrant, byID map[string]mtls.Identity) bool {
	if g.Mode != modeFullDuplex {
		return false
	}
	dev, okDev := byID[g.DMLink]
	gcs, okGCS := byID[g.GCS]
	return okDev && okGCS && dev.Role == mtls.RoleDMLink && gcs.Role == mtls.RoleGCS
}

// rejectProcessKeys rejects settings keys plus extra (the other policy document).
// A combined policy file is therefore invalid as identities or as grants.
func rejectProcessKeys(raw []byte, extra string) error {
	return rejectKeys(raw, extra, "listen", "server_name", "ca_file", "cert_file", "key_file", "kafka", "postgres", "redis")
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
	for i := 0; i+1 < len(n.Content); i += 2 {
		key := n.Content[i].Value
		for _, name := range names {
			if key == name {
				return ErrInvalidConfig
			}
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
