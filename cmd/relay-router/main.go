package main

import (
	"os"

	"mavlink-device-router-service/router"
)

func main() {
	os.Exit(router.Run(os.Stderr))
}
