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

	"github.com/google/uuid"

	"mavlink-device-router-service/internal/kafka"
	"mavlink-device-router-service/internal/policy"
	"mavlink-device-router-service/internal/postgres"
	"mavlink-device-router-service/internal/presence"
	"mavlink-device-router-service/internal/redis"
)

const statusPeriod = 10 * time.Second

// Run loads settings and the last applied policy, then listens until SIGINT or SIGTERM.
func Run(stderr io.Writer) int {
	settings, err := Load()
	if err != nil {
		return fail(stderr, err)
	}
	cert, pool, err := loadTLS(settings)
	if err != nil {
		return fail(stderr, err)
	}

	rd, err := openRedis(settings.Redis)
	if err != nil {
		return fail(stderr, err)
	}
	defer func() { _ = rd.Close() }()
	fmt.Fprintf(stderr, "redis connected addr=%s:%s db=%d\n", settings.Redis.Host, settings.Redis.Port, settings.Redis.DB)

	fmt.Fprintln(stderr, "postgres enabled")
	pg, err := openPostgres(settings.Postgres)
	if err != nil {
		return fail(stderr, err)
	}
	defer pg.Close()

	kc, err := kafka.Open(settings.Kafka.Brokers, settings.Kafka.DialTimeout, settings.Kafka.Username, settings.Kafka.Password)
	if err != nil {
		return fail(stderr, err)
	}
	defer kc.Close()
	fmt.Fprintf(stderr, "kafka connected brokers=%d\n", kc.BrokerCount())

	prod, err := kc.NewSyncProducer()
	if err != nil {
		return fail(stderr, err)
	}
	routerInstanceID := uuid.NewString()
	presencePub := presence.NewKafkaPublisher(settings.Kafka.PresenceTopic, prod, stderr)
	presenceSvc := presence.New(presence.Config{
		RouterInstanceID: routerInstanceID,
		Store: presence.NewRedisStore(rd, presence.KeyPrefixes{
			Session: settings.Redis.PresenceSessionPrefix,
			Router:  settings.Redis.PresenceRouterPrefix,
		}),
		Publisher:        presencePub,
		Log:              stderr,
	})
	presenceSvc.Start()
	defer presenceSvc.Shutdown(context.Background())
	fmt.Fprintf(stderr, "presence enabled router_instance_id=%s topic=%s\n", routerInstanceID, settings.Kafka.PresenceTopic)

	r := New(cert, pool, WithLog(stderr), WithPresence(presenceSvc))
	defer r.Close()

	store := postgres.NewStore(pg)
	rec, ok, err := store.Load(context.Background())
	if err != nil {
		return fail(stderr, fmt.Errorf("postgres policy load: %w", err))
	}
	if !ok {
		fmt.Fprintln(stderr, "postgres policy empty")
		logPolicySnapshot(stderr, "postgres", 0, policy.Snapshot{})
	} else {
		file, err := fileFromRecord(rec)
		if err != nil {
			return fail(stderr, fmt.Errorf("postgres policy apply: %w", err))
		}
		r.Apply(file)
		fmt.Fprintf(stderr, "postgres policy revision=%d\n", rec.Revision)
		logPolicySnapshot(stderr, "postgres", rec.Revision, rec.Snapshot)
	}

	cons, err := kc.Consume(settings.Kafka.PolicyTopic, settings.Kafka.GroupID, func(ctx context.Context, value []byte) error {
		return applyKafkaPolicy(ctx, r, store, stderr, value)
	}, stderr)
	if err != nil {
		return fail(stderr, err)
	}
	defer cons.Close()
	fmt.Fprintf(stderr, "kafka policy consumer topic=%s group=%s\n", settings.Kafka.PolicyTopic, settings.Kafka.GroupID)

	if err := r.Listen(settings.Listen); err != nil {
		return fail(stderr, err)
	}

	code := runUntilSignal(stderr, r.Stats)
	// Emit router_shutdown while presence sessions are still active, before closing conns.
	fmt.Fprintln(stderr, "presence shutdown")
	presenceSvc.Shutdown(context.Background())
	return code
}

func openPostgres(s PostgresSettings) (*postgres.Pool, error) {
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

func openRedis(s RedisSettings) (*redis.Client, error) {
	return redis.Open(redis.Config{
		Host:         s.Host,
		Port:         s.Port,
		Password:     s.Password,
		DB:           s.DB,
		DialTimeout:  s.DialTimeout,
		ReadTimeout:  s.ReadTimeout,
		WriteTimeout: s.WriteTimeout,
		PoolSize:     s.PoolSize,
		MaxRetries:   s.MaxRetries,
	})
}

func fail(stderr io.Writer, err error) int {
	fmt.Fprintln(stderr, err)
	return 1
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
