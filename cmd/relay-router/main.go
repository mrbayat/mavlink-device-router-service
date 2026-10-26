package main

import (
	"flag"
	"fmt"
	"os"

	"mavlink-device-router-service/router"
)

func main() {
	config := flag.String("config", "", "router YAML file")
	flag.Parse()
	if *config == "" {
		fmt.Fprintln(os.Stderr, "relay-router: --config is required")
		os.Exit(2)
	}
	os.Exit(router.Run(*config, os.Stderr))
}
