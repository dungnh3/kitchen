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
	Module      string
	Dir         string
	Name        string
	Description string
	CI          string
	CIWorkflow  string
	// KitchenVersion is the version of the kitchen modules in go.mod.
	KitchenVersion string
	Yes            bool
	// set records the flags given on the command line; the questions skip
	// them.
	set map[string]bool
}

// CI modes.
const (
	ciStandalone = "standalone"
	ciReusable   = "reusable"
)

func (p *projectParams) addFlags(fs *flag.FlagSet, example, nameUsage string) {
	fs.StringVar(&p.Module, "module", "", "Go module path of the new project, e.g. "+example+" (required)")
	fs.StringVar(&p.Dir, "dir", "", "output directory; must not exist or be empty (default: last element of -module)")
	fs.StringVar(&p.Name, "name", "", nameUsage+" (default: last element of -module)")
	fs.StringVar(&p.Description, "description", "", "one-line description for the README")
	fs.StringVar(&p.CI, "ci", ciStandalone, `CI workflow: "standalone" (self-contained GitHub Actions) or "reusable"`)
	fs.StringVar(&p.CIWorkflow, "ci-workflow", "", "reusable workflow for -ci=reusable: owner/repo/.github/workflows/file.yml@<40-char commit SHA>")
	fs.StringVar(&p.KitchenVersion, "kitchen-version", defaultKitchenVersion, "version of the kitchen modules required in go.mod")
	fs.BoolVar(&p.Yes, "yes", false, "never prompt; use flags only")
}

func (p *projectParams) applyDefaults(description string) {
	base := path.Base(p.Module)
	if p.Name == "" {
		p.Name = base
	}
	if p.Dir == "" {
		p.Dir = base
	}
	if p.Description == "" {
		p.Description = description
	}
}

var (
	nameRE     = regexp.MustCompile(`^[a-z][a-z0-9-]*[a-z0-9]$`)
	workflowRE = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/\.github/workflows/[A-Za-z0-9_.-]+\.ya?ml@[0-9a-f]{40}$`)
	semverRE   = regexp.MustCompile(`^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$`)
)

func (p *projectParams) validate() []error {
	var errs []error
	if p.Module == "" {
		errs = append(errs, errors.New("-module is required"))
	} else if err := validateModule(p.Module); err != nil {
		errs = append(errs, err)
	}
	if err := validateName(p.Name); err != nil {
		errs = append(errs, err)
	}
	if err := validateDescription(p.Description); err != nil {
		errs = append(errs, err)
	}
	switch p.CI {
	case ciStandalone:
		if p.CIWorkflow != "" {
			errs = append(errs, errors.New("-ci-workflow requires -ci=reusable"))
		}
	case ciReusable:
		if err := validateWorkflow(p.CIWorkflow); err != nil {
			errs = append(errs, err)
		}
	default:
		errs = append(errs, fmt.Errorf("-ci %q: want %q or %q", p.CI, ciStandalone, ciReusable))
	}
	if !semverRE.MatchString(p.KitchenVersion) {
		errs = append(errs, fmt.Errorf("-kitchen-version %q is not a semantic version", p.KitchenVersion))
	}
	if p.Dir != strings.TrimSpace(p.Dir) {
		errs = append(errs, fmt.Errorf("-dir %q has spaces at its start or end", p.Dir))
	}
	if p.Dir != "" && filepath.Clean(p.Dir) == "." {
		if entries, err := os.ReadDir(p.Dir); err == nil && len(entries) > 0 {
			errs = append(errs, scaffold.ErrNotEmpty)
		}
	}
	return errs
}

func validateModule(m string) error {
	if err := module.CheckPath(m); err != nil {
		return fmt.Errorf("-module: %w", err)
	}
	return nil
}

func validateWorkflow(w string) error {
	if !workflowRE.MatchString(w) {
		return fmt.Errorf("-ci-workflow %q: want owner/repo/.github/workflows/file.yml@<40-char commit SHA> (tags and branches are mutable)", w)
	}
	return nil
}

// setFlags returns the names of the flags set on the command line.
func setFlags(fs *flag.FlagSet) map[string]bool {
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	return set
}

// askProject asks for the module, name, directory and description that
// were not given as flags. defaultDesc is the description used when the
// user keeps the default.
func (p *projectParams) askProject(ctx context.Context, a asker, example, nameTitle, defaultDesc string) error {
	if !p.set["module"] {
		if err := a.input(ctx, question{
			id: "module", title: "Go module path", placeholder: example, validate: validateModule,
		}, &p.Module); err != nil {
			return err
		}
	}
	base := path.Base(p.Module)
	if !p.set["name"] {
		p.Name = base
		if err := a.input(ctx, question{
			id: "name", title: nameTitle, help: "Lower-case letters, digits and dashes.", validate: validateName,
		}, &p.Name); err != nil {
			return err
		}
	}
	if !p.set["dir"] {
		p.Dir = base
		if err := a.input(ctx, question{
			id: "dir", title: "Output directory", help: "It must not exist or must be empty.", validate: validateDir,
		}, &p.Dir); err != nil {
			return err
		}
	}
	if !p.set["description"] {
		p.Description = defaultDesc
		if err := a.input(ctx, question{
			id: "description", title: "Description", help: "One line for the README.", validate: validateDescription,
		}, &p.Description); err != nil {
			return err
		}
	}
	return nil
}

// askCI asks for the CI workflow when it was not given as a flag, and for
// the reusable workflow when that is the choice.
func (p *projectParams) askCI(ctx context.Context, a asker) error {
	if !p.set["ci"] {
		if err := a.choose(ctx, question{id: "ci", title: "CI workflow", options: []option{
			{"Self-contained GitHub Actions", ciStandalone},
			{"Reusable workflow pinned to a commit", ciReusable},
		}}, &p.CI); err != nil {
			return err
		}
	}
	if p.CI == ciReusable && !p.set["ci-workflow"] {
		if err := a.input(ctx, question{
			id: "ci-workflow", title: "Reusable workflow",
			placeholder: "acme/devops-workflows/.github/workflows/go.yml@<sha>", validate: validateWorkflow,
		}, &p.CIWorkflow); err != nil {
			return err
		}
	}
	return nil
}

func validateName(n string) error {
	if !nameRE.MatchString(n) {
		return fmt.Errorf("-name %q: use lower-case letters, digits and dashes", n)
	}
	return nil
}

func validateDescription(d string) error {
	if strings.ContainsAny(d, "\n\r") {
		return errors.New("-description must be one line")
	}
	return nil
}

// validateDir refuses a directory that is not empty or a path that is a
// file, so the user hears it before answering the remaining questions.
func validateDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("-dir must not be empty")
	}
	if dir != strings.TrimSpace(dir) {
		return fmt.Errorf("-dir %q has spaces at its start or end", dir)
	}
	st, err := os.Stat(dir)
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
	if len(entries) > 0 {
		return fmt.Errorf("-dir %q: %w", dir, scaffold.ErrNotEmpty)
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
