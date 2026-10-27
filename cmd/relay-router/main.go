package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/joho/godotenv"

	"mavlink-device-router-service/router"
)

func main() {
	_ = godotenv.Load()
	config := flag.String("config", "", "router settings YAML")
	identities := flag.String("identities", "", "router identities YAML")
	grants := flag.String("grants", "", "router grants YAML")
	flag.Parse()
	if *config == "" || *identities == "" || *grants == "" {
		fmt.Fprintln(os.Stderr, "relay-router: --config, --identities, and --grants are required")
		os.Exit(2)
	}
	os.Exit(router.Run(*config, *identities, *grants, os.Stderr))
}
