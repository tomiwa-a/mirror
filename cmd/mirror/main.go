package main

import (
	"os"

	"github.com/tomiwa-a/mirror/internal/cli"
)

func main() {
	os.Exit(cli.Execute())
}
