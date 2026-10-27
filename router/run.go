package router

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const statusPeriod = 10 * time.Second

// Run loads settings and policy, then listens until SIGINT or SIGTERM.
// SIGHUP reloads only the policy path. An unusable initial file does not listen.
func Run(configPath, policyPath string, stderr io.Writer) int {
	settings, err := LoadSettings(configPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	policy, err := LoadPolicy(policyPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	cert, pool, err := loadTLS(settings)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	r := New(cert, pool, WithLog(stderr))
	r.Apply(policy)
	if err := r.Listen(settings.Listen); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer r.Close()

	go watchReload(policyPath, stderr, r.Reload)
	return runUntilSignal(stderr, r.Stats)
}

func watchReload(path string, stderr io.Writer, reload func(string) error) {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	for range hup {
		if err := reload(path); err != nil {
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
