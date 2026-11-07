package router

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mavlink-device-router-service/mtls"
)

const testPostgres = `
postgres:
  enabled: true
  database: mavlink_device_router
  sslmode: disable
  max_conns: 10
  min_conns: 1
  max_conn_lifetime: 30m
  max_conn_idle_time: 5m
  health_check_period: 30s
  connect_timeout: 5s
  application_name: mavlink-device-router-service
`

const testKafka = `
kafka:
  enabled: true
  dial_timeout: 5s
  policy_topic: mavlink.router.policy.events
  presence_topic: mavlink.router.presence.events
  group_id: mavlink-device-router-test
`

const testRedis = `
redis:
  enabled: true
  dial_timeout: 5s
  read_timeout: 3s
  write_timeout: 3s
  pool_size: 10
  max_retries: 3
  keys:
    presence_session_prefix: "presence:"
    presence_router_prefix: "presence:router:"
`

func setPostgresEnv(t *testing.T) {
	t.Helper()
	t.Setenv("POSTGRES_HOST", "127.0.0.1")
	t.Setenv("POSTGRES_PORT", "5432")
	t.Setenv("POSTGRES_USER", "dev")
	t.Setenv("POSTGRES_PASSWORD", "dev")
}

func setKafkaEnv(t *testing.T) {
	t.Helper()
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	t.Setenv("KAFKA_USERNAME", "")
	t.Setenv("KAFKA_PASSWORD", "")
}

func setRedisEnv(t *testing.T) {
	t.Helper()
	t.Setenv("REDIS_HOST", "127.0.0.1")
	t.Setenv("REDIS_PORT", "6379")
	t.Setenv("REDIS_DB", "0")
	t.Setenv("REDIS_PASSWORD", "")
}

func TestLoadRejectsInvalidFiles(t *testing.T) {
	setPostgresEnv(t)
	setKafkaEnv(t)
	setRedisEnv(t)
	okIdent := `
identities:
  - id: device-a
    role: dm_link
    fingerprint: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  - id: gcs-a
    role: gcs
    fingerprint: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
`
	okGrants := `
grants:
  - dm_link: device-a
    gcs: gcs-a
    mode: full-duplex
`
	settings := `
listen: 127.0.0.1:5760
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
` + testKafka + testRedis + testPostgres
	if _, err := parseSettings([]byte(settings)); err != nil {
		t.Fatal(err)
	}
	table, err := parseIdentities([]byte(okIdent))
	if err != nil {
		t.Fatal(err)
	}
	ids := identitiesByID(table)
	if _, err := parseGrants([]byte(okGrants), ids); err != nil {
		t.Fatal(err)
	}

	combined := okIdent + okGrants
	if _, err := parseIdentities([]byte(combined)); err == nil {
		t.Fatal("combined file accepted as identities")
	}
	if _, err := parseGrants([]byte(combined), ids); err == nil {
		t.Fatal("combined file accepted as grants")
	}
	if _, err := parseSettings([]byte(settings + combined)); err == nil {
		t.Fatal("combined file accepted as settings")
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
		strings.Replace(okIdent, "  - id: device-a", "  - id: \"\"", 1),
		strings.Replace(okIdent, "    role: dm_link", "    role: router", 1),
	} {
		if _, err := parseIdentities([]byte(raw)); err == nil {
			t.Fatalf("identities case %d accepted", i)
		}
	}
	for i, raw := range []string{
		strings.Replace(okGrants, "mode: full-duplex", "mode: read-only", 1),
		strings.Replace(okGrants, "dm_link: device-a", "dm_link: missing", 1),
		strings.Replace(okGrants, "gcs: gcs-a", "gcs: device-a", 1),
	} {
		if _, err := parseGrants([]byte(raw), ids); err == nil {
			t.Fatalf("grants case %d accepted", i)
		}
	}

	dir := t.TempDir()
	if _, err := LoadSettings(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Fatal("missing settings accepted")
	}
	if _, err := LoadIdentities(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Fatal("missing identities accepted")
	}
	if _, err := LoadGrants(filepath.Join(dir, "missing.yaml"), ids); err == nil {
		t.Fatal("missing grants accepted")
	}

	emptyIdents, err := parseIdentities([]byte("identities: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	emptyGrants, err := parseGrants([]byte("grants: []\n"), identitiesByID(emptyIdents))
	if err != nil {
		t.Fatal(err)
	}
	if len(emptyGrants) != 0 {
		t.Fatal("zero grants should be valid")
	}
}

func TestLoadResolvesRelativeCertPaths(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "router.yaml")
	setPostgresEnv(t)
	setKafkaEnv(t)
	setRedisEnv(t)
	raw := `
listen: 127.0.0.1:0
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
` + testKafka + testRedis + testPostgres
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
	if !f.Kafka.Enabled || !f.Postgres.Enabled || !f.Redis.Enabled {
		t.Fatalf("kafka=%t postgres=%t redis=%t", f.Kafka.Enabled, f.Postgres.Enabled, f.Redis.Enabled)
	}
}

func TestParseSettings_KafkaSection(t *testing.T) {
	setPostgresEnv(t)
	setRedisEnv(t)
	base := `
listen: 127.0.0.1:5760
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
` + testRedis + testPostgres
	if _, err := parseSettings([]byte(base)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing kafka err=%v", err)
	}
	if _, err := parseSettings([]byte(base + "kafka:\n  enabled: false\n  dial_timeout: not-a-duration\n")); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("disabled kafka err=%v", err)
	}

	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	for i, extra := range []string{
		"kafka:\n  enabled: true\n  dial_timeout: 0s\n  policy_topic: t\n  presence_topic: p\n  group_id: g\n",
		"kafka:\n  enabled: true\n  dial_timeout: -1s\n  policy_topic: t\n  presence_topic: p\n  group_id: g\n",
		"kafka:\n  enabled: true\n  dial_timeout: nope\n  policy_topic: t\n  presence_topic: p\n  group_id: g\n",
		"kafka:\n  enabled: true\n  dial_timeout: 5s\n",
		"kafka:\n  enabled: true\n  dial_timeout: 5s\n  policy_topic: t\n",
		"kafka:\n  enabled: true\n  dial_timeout: 5s\n  group_id: g\n",
		"kafka:\n  enabled: true\n  dial_timeout: 5s\n  policy_topic: \"\"\n  presence_topic: p\n  group_id: g\n",
		"kafka:\n  enabled: true\n  dial_timeout: 5s\n  policy_topic: t\n  presence_topic: \"\"\n  group_id: g\n",
		"kafka:\n  enabled: true\n  dial_timeout: 5s\n  policy_topic: t\n  group_id: g\n",
	} {
		if _, err := parseSettings([]byte(base + extra)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid kafka case %d err=%v", i, err)
		}
	}

	t.Setenv("KAFKA_BROKERS", "")
	if _, err := parseSettings([]byte(base + testKafka)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty brokers err=%v", err)
	}
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092,")
	if _, err := parseSettings([]byte(base + testKafka)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("blank broker err=%v", err)
	}

	t.Setenv("KAFKA_BROKERS", " 127.0.0.1:9092 , 127.0.0.1:9093 ")
	t.Setenv("KAFKA_USERNAME", "only-user")
	t.Setenv("KAFKA_PASSWORD", "")
	got, err := parseSettings([]byte(base + testKafka))
	if err != nil {
		t.Fatal(err)
	}
	if !got.Kafka.Enabled || len(got.Kafka.Brokers) != 2 || got.Kafka.Brokers[0] != "127.0.0.1:9092" {
		t.Fatalf("brokers=%v", got.Kafka.Brokers)
	}
	if got.Kafka.PolicyTopic != "mavlink.router.policy.events" || got.Kafka.PresenceTopic != "mavlink.router.presence.events" || got.Kafka.GroupID != "mavlink-device-router-test" {
		t.Fatalf("topic=%q presence=%q group=%q", got.Kafka.PolicyTopic, got.Kafka.PresenceTopic, got.Kafka.GroupID)
	}
}

func TestPolicyFilesRejectKafkaKey(t *testing.T) {
	ident := `
identities: []
kafka:
  enabled: false
`
	if _, err := parseIdentities([]byte(ident)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("identities kafka err=%v", err)
	}
	if _, err := parseGrants([]byte("grants: []\nkafka:\n  enabled: false\n"), map[string]mtls.Identity{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("grants kafka err=%v", err)
	}
}

func TestParseSettings_PostgresSection(t *testing.T) {
	setKafkaEnv(t)
	setRedisEnv(t)
	base := `
listen: 127.0.0.1:5760
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
` + testKafka + testRedis
	if _, err := parseSettings([]byte(base)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing postgres err=%v", err)
	}
	if _, err := parseSettings([]byte(base + "postgres:\n  enabled: false\n  connect_timeout: nope\n")); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("disabled postgres err=%v", err)
	}

	valid := testPostgres
	t.Setenv("POSTGRES_HOST", "127.0.0.1")
	t.Setenv("POSTGRES_PORT", "5432")
	t.Setenv("POSTGRES_USER", "dev")
	t.Setenv("POSTGRES_PASSWORD", "dev")
	for i, extra := range []string{
		"postgres:\n  enabled: true\n  database: mavlink_device_router\n  sslmode: disable\n  max_conns: 10\n  min_conns: 1\n  max_conn_lifetime: 0s\n  max_conn_idle_time: 5m\n  health_check_period: 30s\n  connect_timeout: 5s\n  application_name: router\n",
		"postgres:\n  enabled: true\n  database: \"\"\n  sslmode: disable\n  max_conns: 10\n  min_conns: 1\n  max_conn_lifetime: 30m\n  max_conn_idle_time: 5m\n  health_check_period: 30s\n  connect_timeout: 5s\n  application_name: router\n",
		"postgres:\n  enabled: true\n  database: db\n  sslmode: disable\n  max_conns: 0\n  min_conns: 0\n  max_conn_lifetime: 30m\n  max_conn_idle_time: 5m\n  health_check_period: 30s\n  connect_timeout: 5s\n  application_name: router\n",
	} {
		if _, err := parseSettings([]byte(base + extra)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid postgres case %d err=%v", i, err)
		}
	}
	got, err := parseSettings([]byte(base + valid))
	if err != nil || !got.Postgres.Enabled || got.Postgres.Database != "mavlink_device_router" {
		t.Fatalf("valid postgres: %+v err=%v", got.Postgres, err)
	}
}

func TestPolicyFilesRejectPostgresKey(t *testing.T) {
	if _, err := parseIdentities([]byte("identities: []\npostgres:\n  enabled: false\n")); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("identities postgres err=%v", err)
	}
	if _, err := parseGrants([]byte("grants: []\npostgres:\n  enabled: false\n"), map[string]mtls.Identity{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("grants postgres err=%v", err)
	}
}

func TestParseSettings_RedisSection(t *testing.T) {
	setPostgresEnv(t)
	setKafkaEnv(t)
	base := `
listen: 127.0.0.1:5760
server_name: router.local
ca_file: ca.pem
cert_file: server.pem
key_file: server.key
` + testKafka + testPostgres
	if _, err := parseSettings([]byte(base)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing redis err=%v", err)
	}
	if _, err := parseSettings([]byte(base + "redis:\n  enabled: false\n  dial_timeout: nope\n")); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("disabled redis err=%v", err)
	}

	t.Setenv("REDIS_HOST", "127.0.0.1")
	t.Setenv("REDIS_PORT", "6379")
	t.Setenv("REDIS_DB", "0")
	t.Setenv("REDIS_PASSWORD", "")
	keys := "\n  keys:\n    presence_session_prefix: \"presence:\"\n    presence_router_prefix: \"presence:router:\"\n"
	for i, extra := range []string{
		"redis:\n  enabled: true\n  dial_timeout: 0s\n  read_timeout: 3s\n  write_timeout: 3s\n  pool_size: 10\n  max_retries: 3" + keys,
		"redis:\n  enabled: true\n  dial_timeout: 5s\n  read_timeout: 3s\n  write_timeout: 3s\n  pool_size: 0\n  max_retries: 3" + keys,
		"redis:\n  enabled: true\n  dial_timeout: 5s\n  read_timeout: 3s\n  write_timeout: 3s\n  pool_size: 10\n  max_retries: -1" + keys,
		"redis:\n  enabled: true\n  dial_timeout: 5s\n  read_timeout: 3s\n  write_timeout: 3s\n  pool_size: 10\n  max_retries: 3\n",
	} {
		if _, err := parseSettings([]byte(base + extra)); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid redis case %d err=%v", i, err)
		}
	}

	t.Setenv("REDIS_HOST", "")
	if _, err := parseSettings([]byte(base + testRedis)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty host err=%v", err)
	}
	t.Setenv("REDIS_HOST", "127.0.0.1")
	t.Setenv("REDIS_PORT", "not-a-port")
	if _, err := parseSettings([]byte(base + testRedis)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad port err=%v", err)
	}
	t.Setenv("REDIS_PORT", "6379")
	t.Setenv("REDIS_DB", "-1")
	if _, err := parseSettings([]byte(base + testRedis)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad db err=%v", err)
	}

	t.Setenv("REDIS_DB", "2")
	t.Setenv("REDIS_PASSWORD", "secret")
	got, err := parseSettings([]byte(base + testRedis))
	if err != nil {
		t.Fatal(err)
	}
	if !got.Redis.Enabled || got.Redis.Host != "127.0.0.1" || got.Redis.Port != "6379" || got.Redis.DB != 2 {
		t.Fatalf("redis=%+v", got.Redis)
	}
	if got.Redis.Password != "secret" || got.Redis.PoolSize != 10 || got.Redis.MaxRetries != 3 {
		t.Fatalf("redis=%+v", got.Redis)
	}
	if got.Redis.PresenceSessionPrefix != "presence:" || got.Redis.PresenceRouterPrefix != "presence:router:" {
		t.Fatalf("redis keys=%+v", got.Redis)
	}
}

func TestPolicyFilesRejectRedisKey(t *testing.T) {
	if _, err := parseIdentities([]byte("identities: []\nredis:\n  enabled: false\n")); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("identities redis err=%v", err)
	}
	if _, err := parseGrants([]byte("grants: []\nredis:\n  enabled: false\n"), map[string]mtls.Identity{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("grants redis err=%v", err)
	}
}
