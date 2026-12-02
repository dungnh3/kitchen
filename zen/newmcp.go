package main

import (
	"context"
	"embed"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

//go:embed all:templates
var templatesFS embed.FS

// Versions written into generated projects. Bump them together with the
// golden files (go test ./... -update).
const (
	defaultMCPKitVersion  = "v0.1.0"
	defaultKitchenVersion = "v0.1.0"
	goSDKVersion          = "v1.8.0"
	goDirective           = "1.26.0"
	goImage               = "1.27-alpine3.24"
	runtimeImage          = "gcr.io/distroless/static-debian13:nonroot"
	golangciLintVersion   = "v2.15.0"
)

type mcpParams struct {
	projectParams
	MCPKitVersion string
}

// templateData is what the templates see.
type templateData struct {
	mcpParams
	GoSDKVersion        string
	GoDirective         string
	GoImage             string
	RuntimeImage        string
	GolangciLintVersion string
}

// newMCP runs "zen new mcp". ask is nil without a terminal; with one, a
// missing -module (and no -yes) starts the questions.
func newMCP(ctx context.Context, args []string, ask asker, stdout, stderr io.Writer) error {
	p, err := parseMCPFlags(args, stderr)
	if err != nil {
		return err
	}
	interactive := ask != nil && p.Module == "" && !p.Yes
	if interactive {
		if err := askMCP(ctx, ask, &p); err != nil {
			return err
		}
	}
	p.applyDefaults()
	if err := p.validate(); err != nil {
		return err
	}
	if interactive {
		if err := confirmCreate(ctx, ask, p.Dir); err != nil {
			return err
		}
	}
	files, get, err := renderMCPRefs(p)
	if err != nil {
		return err
	}
	if err := scaffold.Write(p.Dir, files); err != nil {
		return err
	}
	goGetStep := ""
	if len(get) > 0 {
		goGetStep = "  " + goGet(get) + "\n"
	}
	_, _ = fmt.Fprintf(stdout, "Created %s (%d files).\n\nNext steps:\n%s%s  go mod tidy\n  make test\n  make run\n",
		p.Dir, len(files), cdStep(p.Dir), goGetStep)
	return nil
}

func parseMCPFlags(args []string, stderr io.Writer) (mcpParams, error) {
	var p mcpParams
	fs := flag.NewFlagSet("zen new mcp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	p.addFlags(fs, "github.com/acme/mcp-notes", "server name reported to clients")
	fs.StringVar(&p.MCPKitVersion, "mcpkit-version", defaultRef, "mcpkit version: a semantic version, or a branch or commit that go get resolves into a pseudo-version")
	if err := parseFlags(fs, args); err != nil {
		return p, err
	}
	p.set = setFlags(fs)
	return p, nil
}

func (p *mcpParams) validate() error {
	errs := p.projectParams.validate()
	if err := validateVersion("-mcpkit-version", p.MCPKitVersion); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func renderMCP(p mcpParams) (scaffold.Files, error) {
	files, _, err := renderMCPRefs(p)
	return files, err
}

// renderMCPRefs renders the project. The kitchen requirements whose version
// is a branch or a commit are left out of go.mod and returned as "go get"
// arguments.
func renderMCPRefs(p mcpParams) (scaffold.Files, []string, error) {
	tp := p
	tp.KitchenVersion, tp.MCPKitVersion = releaseOr(p.KitchenVersion), releaseOr(p.MCPKitVersion)
	files, err := scaffold.Render(templatesFS, "templates/mcp", templateData{
		mcpParams:           tp,
		GoSDKVersion:        goSDKVersion,
		GoDirective:         goDirective,
		GoImage:             goImage,
		RuntimeImage:        runtimeImage,
		GolangciLintVersion: golangciLintVersion,
	})
	if err != nil {
		return nil, nil, err
	}
	get, err := floatKitchen(files, p.Module, func(path string) string {
		if path == kitchenPath+"/mcpkit" {
			return p.MCPKitVersion
		}
		return p.KitchenVersion
	})
	return files, get, err
}

// askMCP asks, one at a time, for the values not given as flags.
func askMCP(ctx context.Context, a asker, p *mcpParams) error {
	return p.askProject(ctx, a, "github.com/acme/mcp-notes", "Server name")
}
