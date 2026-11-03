package devcert

import (
	"flag"
	"fmt"
	"io"
)

// Run is the cmd/devcert entry point. args are the command and flags.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) < 1 {
		fmt.Fprintln(stderr, "usage: devcert <init-ca|server|client> [flags]")
		return 2
	}
	switch args[0] {
	case "init-ca":
		return runInitCA(args[1:], stderr)
	case "server":
		return runServer(args[1:], stderr)
	case "client":
		return runClient(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "devcert: unknown command %q\n", args[0])
		return 2
	}
}

func runInitCA(args []string, stderr io.Writer) int {
	fs := cmdFlags("init-ca", stderr)
	out := fs.String("out", "", "output directory")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *out == "" {
		fmt.Fprintln(stderr, "init-ca: --out is required")
		return 2
	}
	if _, err := InitCA(*out); err != nil {
		return printErr(stderr, err)
	}
	return 0
}

func runServer(args []string, stderr io.Writer) int {
	fs := cmdFlags("server", stderr)
	caDir := fs.String("ca", "", "CA directory")
	dns := fs.String("dns", "", "server DNS name for SAN")
	out := fs.String("out", "", "output directory")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *caDir == "" || *dns == "" || *out == "" {
		fmt.Fprintln(stderr, "server: --ca, --dns, and --out are required")
		return 2
	}
	ca, err := LoadCA(*caDir)
	if err != nil {
		return printErr(stderr, err)
	}
	if err := ca.IssueServer(*out, *dns, LeafValidity()); err != nil {
		return printErr(stderr, err)
	}
	return 0
}

func runClient(args []string, stdout, stderr io.Writer) int {
	fs := cmdFlags("client", stderr)
	caDir := fs.String("ca", "", "CA directory")
	id := fs.String("id", "", "client id")
	role := fs.String("role", "", "dm_link or gcs")
	out := fs.String("out", "", "output directory")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *caDir == "" || *id == "" || *role == "" || *out == "" {
		fmt.Fprintln(stderr, "client: --ca, --id, --role, and --out are required")
		return 2
	}
	ca, err := LoadCA(*caDir)
	if err != nil {
		return printErr(stderr, err)
	}
	fp, err := ca.IssueClient(*out, *id, *role, LeafValidity())
	if err != nil {
		return printErr(stderr, err)
	}
	fmt.Fprintln(stdout, fp)
	return 0
}

func cmdFlags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func printErr(w io.Writer, err error) int {
	fmt.Fprintln(w, err)
	return 1
}
