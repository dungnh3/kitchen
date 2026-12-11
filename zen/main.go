// Command zen generates gRPC + REST services that use the kitchen libraries.
//
// Usage:
//
//	zen new service [flags]  create a service
//	zen version
//
// Run "zen new service -h" for the flags. With a terminal, "zen new
// service" without -module asks for the missing values one question at a
// time, skipping the ones given as flags. With -yes or without a terminal it
// uses flags only, which suits CI.
package main

import (
	"context"
	"embed"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
)

//go:embed all:templates
var templatesFS embed.FS

// Versions written into generated services. Bump them together with the
// golden files (go test ./... -update).
const (
	defaultKitchenVersion = "v0.3.0"
	goDirective           = "1.26.0"
	goImage               = "1.27-alpine3.24"
	runtimeImage          = "gcr.io/distroless/static-debian13:nonroot"
	golangciLintVersion   = "v2.15.0"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

const usage = `zen generates gRPC + REST services that use github.com/dungnh3/kitchen.

Usage:
  zen new service [flags]  create a service (run with -h for flags)
  zen version              print the version
`

func run(ctx context.Context, args []string, stdin *os.File, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	var err error
	ask := askerFor(stdin, stderr)
	switch args[0] {
	case "new":
		if len(args) < 2 {
			_, _ = fmt.Fprint(stderr, usage)
			return 2
		}
		switch args[1] {
		case "service":
			err = newService(ctx, args[2:], ask, generateService, stdout, stderr)
		default:
			err = fmt.Errorf("unknown template %q: zen generates services only (zen new service)", args[1])
		}
	case "version":
		_, _ = fmt.Fprintln(stdout, version())
	case "help", "-h", "--help":
		_, _ = fmt.Fprint(stdout, usage)
	default:
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errUsage):
		return 2
	case errors.Is(err, errCanceled):
		_, _ = fmt.Fprintln(stderr, "zen: canceled; nothing was written")
		return 1
	default:
		_, _ = fmt.Fprintln(stderr, "zen:", err)
		return 1
	}
}

// errUsage reports a flag error already printed by the flag package.
var errUsage = errors.New("usage")

func version() string {
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
		return bi.Main.Version
	}
	return "devel"
}
