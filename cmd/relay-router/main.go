package main

import (
	"flag"
	"fmt"
	"os"

	"mavlink-device-router-service/router"
)

func main() {
	config := flag.String("config", "", "router settings YAML")
	policy := flag.String("policy", "", "router policy YAML")
	flag.Parse()
	if *config == "" || *policy == "" {
		fmt.Fprintln(os.Stderr, "relay-router: --config and --policy are required")
		os.Exit(2)
	}
	os.Exit(router.Run(*config, *policy, os.Stderr))
}
