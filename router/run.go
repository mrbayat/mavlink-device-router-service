package router

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mavlink-device-router-service/internal/kafka"
	"mavlink-device-router-service/internal/postgres"
)

const statusPeriod = 10 * time.Second

// Run loads settings, then either files or the last applied policy, and listens until SIGINT or SIGTERM.
func Run(configPath, identitiesPath, grantsPath string, stderr io.Writer) int {
	settings, err := LoadSettings(configPath)
	if err != nil {
		return fail(stderr, err)
	}

	var files *File
	if !settings.Postgres.Enabled {
		files, err = LoadFiles(identitiesPath, grantsPath)
		if err != nil {
			return fail(stderr, err)
		}
	}

	cert, pool, err := loadTLS(settings)
	if err != nil {
		return fail(stderr, err)
	}
	r := New(cert, pool, WithLog(stderr))

	pg, err := openPostgres(settings.Postgres)
	if err != nil {
		return fail(stderr, err)
	}
	if settings.Postgres.Enabled {
		fmt.Fprintln(stderr, "postgres enabled")
		store := postgres.NewStore(pg)
		rec, ok, err := store.Load(context.Background())
		if err != nil {
			pg.Close()
			return fail(stderr, err)
		}
		if !ok {
			fmt.Fprintln(stderr, "postgres policy empty")
		} else {
			file, err := fileFromRecord(rec)
			if err != nil {
				pg.Close()
				return fail(stderr, err)
			}
			r.Apply(file)
			fmt.Fprintf(stderr, "postgres policy revision=%d\n", rec.Revision)
		}
	} else {
		fmt.Fprintln(stderr, "postgres disabled")
		r.Apply(files)
	}

	var kc *kafka.Client
	if settings.Kafka.Enabled {
		kc, err = kafka.Open(settings.Kafka.Brokers, settings.Kafka.DialTimeout, settings.Kafka.Username, settings.Kafka.Password)
		if err != nil {
			if pg != nil {
				pg.Close()
			}
			return fail(stderr, err)
		}
		fmt.Fprintf(stderr, "kafka connected brokers=%d\n", kc.BrokerCount())
	} else {
		fmt.Fprintln(stderr, "kafka disabled")
	}

	if err := r.Listen(settings.Listen); err != nil {
		if kc != nil {
			_ = kc.Close()
		}
		if pg != nil {
			pg.Close()
		}
		return fail(stderr, err)
	}

	if !settings.Postgres.Enabled {
		go watchReload(r, identitiesPath, grantsPath, stderr)
	}
	code := runUntilSignal(stderr, r.Stats)
	if kc != nil {
		_ = kc.Close()
	}
	if pg != nil {
		pg.Close()
	}
	r.Close()
	return code
}

func openPostgres(s PostgresSettings) (*postgres.Pool, error) {
	if !s.Enabled {
		return nil, nil
	}
	return postgres.Open(postgres.Config{
		Host:              s.Host,
		Port:              s.Port,
		User:              s.User,
		Password:          s.Password,
		Database:          s.Database,
		SSLMode:           s.SSLMode,
		MaxConns:          s.MaxConns,
		MinConns:          s.MinConns,
		MaxConnLifetime:   s.MaxConnLifetime,
		MaxConnIdleTime:   s.MaxConnIdleTime,
		HealthCheckPeriod: s.HealthCheckPeriod,
		ConnectTimeout:    s.ConnectTimeout,
		ApplicationName:   s.ApplicationName,
	})
}

func fail(stderr io.Writer, err error) int {
	fmt.Fprintln(stderr, err)
	return 1
}

func watchReload(r *Router, identitiesPath, grantsPath string, stderr io.Writer) {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	for range hup {
		if err := r.Reload(identitiesPath, grantsPath); err != nil {
			fmt.Fprintln(stderr, err)
		}
	}
}

func runUntilSignal(stderr io.Writer, stats func() Stats) int {
	done := make(chan struct{})
	defer close(done)
	go watchStatus(done, stderr, func() string { return FormatStatus(stats()) })

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	return 0
}

func watchStatus(stop <-chan struct{}, stderr io.Writer, line func() string) {
	if stderr == nil {
		return
	}
	write := func() { _, _ = io.WriteString(stderr, line()) }
	tick := time.NewTicker(statusPeriod)
	defer tick.Stop()
	usr1 := make(chan os.Signal, 1)
	signal.Notify(usr1, syscall.SIGUSR1)
	defer signal.Stop(usr1)
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			write()
		case <-usr1:
			write()
		}
	}
}

func loadTLS(s *Settings) (tls.Certificate, *x509.CertPool, error) {
	cert, err := tls.LoadX509KeyPair(s.CertFile, s.KeyFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pem, err := os.ReadFile(s.CAFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return tls.Certificate{}, nil, ErrInvalidConfig
	}
	return cert, pool, nil
}
