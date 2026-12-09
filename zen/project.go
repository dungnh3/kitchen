package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/mod/module"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

// projectParams are the flags shared by every template.
type projectParams struct {
	Module string
	Dir    string
	// Name is the last element of Module: the service name, used for the
	// proto package, telemetry and the local containers.
	Name string
	// KitchenVersion is the version of the kitchen modules: a release, or a
	// branch or commit that "go get" resolves.
	KitchenVersion string
	Yes            bool
	// set records the flags given on the command line; the questions skip
	// them.
	set map[string]bool
}

func (p *projectParams) addFlags(fs *flag.FlagSet, example string) {
	fs.StringVar(&p.Module, "module", "", "Go module path of the new project, e.g. "+example+"; its last element names the service (required)")
	fs.StringVar(&p.Dir, "dir", "", `output directory; must not exist or be empty, apart from a .git. "." generates into the current directory (default: last element of -module)`)
	fs.StringVar(&p.KitchenVersion, "kitchen-version", defaultRef, "version of the kitchen modules: a semantic version, or a branch or commit that go get resolves into a pseudo-version")
	fs.BoolVar(&p.Yes, "yes", false, "never prompt; use flags only")
}

func (p *projectParams) applyDefaults() {
	p.Name = path.Base(p.Module)
	if p.Dir == "" {
		p.Dir = p.Name
	}
}

var (
	nameRE   = regexp.MustCompile(`^[a-z][a-z0-9-]*[a-z0-9]$`)
	semverRE = regexp.MustCompile(`^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$`)
)

func (p *projectParams) validate() []error {
	var errs []error
	if p.Module == "" {
		errs = append(errs, errors.New("-module is required"))
	} else if err := validateModule(p.Module); err != nil {
		errs = append(errs, err)
	}
	if err := validateVersion("-kitchen-version", p.KitchenVersion); err != nil {
		errs = append(errs, err)
	}
	if p.Dir != "" {
		if err := validateDir(p.Dir); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

// validateModule checks the module path and the service name it gives.
func validateModule(m string) error {
	if err := module.CheckPath(m); err != nil {
		return fmt.Errorf("-module: %w", err)
	}
	if name := path.Base(m); !nameRE.MatchString(name) {
		return fmt.Errorf("-module: the last element %q names the service: use lower-case letters, digits and dashes", name)
	}
	return nil
}

// setFlags returns the names of the flags set on the command line.
func setFlags(fs *flag.FlagSet) map[string]bool {
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	return set
}

// askModule asks for the module path when it was not given as a flag. The
// name and the directory follow from it; -dir changes the directory.
func (p *projectParams) askModule(ctx context.Context, a asker, example string) error {
	if p.set["module"] {
		return nil
	}
	return a.input(ctx, question{
		id: "module", title: "Go module path", placeholder: example,
		help:     "Its last element names the service and the directory.",
		validate: validateModuleAndDir,
	}, &p.Module)
}

// validateModuleAndDir checks the module and that its directory can be
// created, so the user hears it before the next question.
func validateModuleAndDir(m string) error {
	if err := validateModule(m); err != nil {
		return err
	}
	return validateDir(path.Base(m))
}

// validateDir refuses a directory that is not empty or a path that is a
// file.
func validateDir(dir string) error {
	if strings.TrimSpace(dir) == "" || dir != strings.TrimSpace(dir) {
		return fmt.Errorf("-dir %q: want a path without spaces at its start or end", dir)
	}
	st, err := os.Stat(dir) //nolint:gosec // the user names the output directory
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil
	case err != nil:
		return err
	case !st.IsDir():
		return fmt.Errorf("-dir %q is a file", dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if scaffold.Occupied(entries) {
		return fmt.Errorf("-dir %q: %w", filepath.Clean(dir), scaffold.ErrNotEmpty)
	}
	return nil
}

// parseFlags parses args into fs and rejects positional arguments.
func parseFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return errUsage
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(fs.Output(), "unexpected arguments: %v\n", fs.Args())
		return errUsage
	}
	return nil
}
