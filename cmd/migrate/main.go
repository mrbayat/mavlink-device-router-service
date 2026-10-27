package main

import (
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/joho/godotenv"

	"mavlink-device-router-service/router"
)

func main() {
	_ = godotenv.Load()
	var (
		configPath     = flag.String("config", "", "router settings YAML")
		migrationsPath = flag.String("path", "file://migrations", "migrations source URL")
		command        = flag.String("cmd", "up", "command: up | down | goto | version | force")
		arg            = flag.String("arg", "", "command argument")
	)
	flag.Parse()
	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "migrate: --config is required")
		os.Exit(2)
	}
	cfg, err := router.LoadSettings(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load configuration: %v\n", err)
		os.Exit(1)
	}
	if !cfg.Postgres.Enabled {
		fmt.Fprintln(os.Stderr, "migrate: postgres is disabled")
		os.Exit(1)
	}
	fmt.Printf("migrate: cmd=%s yaml=%s target=%s:%s/%s\n",
		*command, cfg.Path, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database)
	if err := run(*command, *arg, *migrationsPath, cfg); err != nil {
		exitErr(err, cfg.Postgres.Password)
	}
}

func run(command, arg, path string, cfg *router.Settings) error {
	m, err := migrate.New(path, postgresDSN(cfg))
	if err != nil {
		return err
	}
	defer func() { _, _ = m.Close() }()

	switch command {
	case "up":
		return ignoreNoChange(m.Up())
	case "down":
		if steps, ok := parseInt(arg); ok {
			return ignoreNoChange(m.Steps(-steps))
		}
		return ignoreNoChange(m.Down())
	case "goto":
		v, ok := parseInt(arg)
		if !ok {
			usageAndExit()
		}
		return ignoreNoChange(m.Migrate(uint(v)))
	case "version":
		v, dirty, err := m.Version()
		if err == migrate.ErrNilVersion {
			fmt.Println("version=0 dirty=false")
			return nil
		}
		if err != nil {
			return err
		}
		fmt.Printf("version=%d dirty=%t\n", v, dirty)
		return nil
	case "force":
		v, ok := parseInt(arg)
		if !ok {
			usageAndExit()
		}
		return m.Force(v)
	default:
		usageAndExit()
		return nil
	}
}

func postgresDSN(cfg *router.Settings) string {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.Postgres.User, cfg.Postgres.Password),
		Host:   net.JoinHostPort(cfg.Postgres.Host, cfg.Postgres.Port),
		Path:   "/" + cfg.Postgres.Database,
	}
	q := url.Values{}
	q.Set("sslmode", cfg.Postgres.SSLMode)
	u.RawQuery = q.Encode()
	return u.String()
}

func usageAndExit() {
	fmt.Fprintln(os.Stderr, "Usage: go run ./cmd/migrate --config <file> -cmd <up|down|goto|version|force> [-arg N] [-path file://migrations]")
	os.Exit(2)
}

func exitErr(err error, password string) {
	msg := err.Error()
	if password != "" {
		msg = strings.ReplaceAll(msg, password, "***")
		msg = strings.ReplaceAll(msg, url.QueryEscape(password), "***")
	}
	fmt.Fprintf(os.Stderr, "Migration error: %s\n", msg)
	os.Exit(1)
}

func ignoreNoChange(err error) error {
	if err == migrate.ErrNoChange {
		return nil
	}
	return err
}

func parseInt(s string) (int, bool) {
	if s == "" {
		return 0, false
	}
	i, err := strconv.Atoi(s)
	return i, err == nil
}
