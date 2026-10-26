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

// Run loads path, applies it, then listens until SIGINT or SIGTERM.
// SIGHUP reloads the same path. An unusable initial file does not listen.
func Run(path string, stderr io.Writer) int {
	f, err := Load(path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	cert, pool, err := loadTLS(f)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	r := New(cert, pool, WithLog(stderr))
	r.Apply(f)
	if err := r.Listen(f.Listen); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer r.Close()

	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	go func() {
		for range hup {
			if err := r.Reload(path); err != nil {
				fmt.Fprintln(stderr, err)
			}
		}
	}()

	return runUntilSignal(stderr, r.Stats)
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

func loadTLS(f *File) (tls.Certificate, *x509.CertPool, error) {
	cert, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pem, err := os.ReadFile(f.CAFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return tls.Certificate{}, nil, ErrInvalidConfig
	}
	return cert, pool, nil
}
