package main

import (
	"os"

	"mavlink-device-router-service/devcert"
)

func main() {
	os.Exit(devcert.Run(os.Args[1:], os.Stdout, os.Stderr))
}
