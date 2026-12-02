package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/mod/modfile"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

// defaultRef is where the kitchen modules of a new project point unless a
// version is given: the main branch. go.mod cannot hold a branch, so zen
// leaves the requirement out and "go get <module>@main" adds it as a
// pseudo-version of the current commit.
const defaultRef = "main"

// placeholderVersion stands in for a kitchen version that is a branch or a
// commit while the templates render; the requirement is removed afterwards.
const placeholderVersion = "v0.0.0"

const kitchenPath = "github.com/dungnh3/kitchen"

// refRE matches a branch, tag or commit that "go get" resolves.
var refRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]*$`)

// validateVersion checks the value of a version flag: a semantic version, or
// a branch or commit.
func validateVersion(flag, v string) error {
	if semverRE.MatchString(v) || refRE.MatchString(v) {
		return nil
	}
	return fmt.Errorf("%s %q: want a semantic version, or a branch or commit such as %s", flag, v, defaultRef)
}

// isKitchenModule reports whether path is a kitchen module other than the
// project's own.
func isKitchenModule(path, own string) bool {
	return path != own && (path == kitchenPath || strings.HasPrefix(path, kitchenPath+"/"))
}

// floatKitchen removes from the go.mod in files every kitchen requirement
// whose version (ref gives it for a module path) is a branch or a commit
// rather than a release, and returns them as module@ref arguments for "go
// get", sorted. go.mod cannot hold such a version, and a placeholder would
// not resolve.
func floatKitchen(files scaffold.Files, own string, ref func(path string) string) ([]string, error) {
	b, ok := files["go.mod"]
	if !ok {
		return nil, nil
	}
	f, err := modfile.Parse("go.mod", b, nil)
	if err != nil {
		return nil, fmt.Errorf("go.mod: %w", err)
	}
	var get []string
	for _, r := range slices.Clone(f.Require) {
		v := ref(r.Mod.Path)
		if !isKitchenModule(r.Mod.Path, own) || semverRE.MatchString(v) {
			continue
		}
		get = append(get, r.Mod.Path+"@"+v)
		if err := f.DropRequire(r.Mod.Path); err != nil {
			return nil, err
		}
	}
	if len(get) == 0 {
		return nil, nil
	}
	f.Cleanup()
	if files["go.mod"], err = f.Format(); err != nil {
		return nil, err
	}
	slices.Sort(get)
	return get, nil
}

// releaseOr returns v when it is a release, else the placeholder the
// templates render.
func releaseOr(v string) string {
	if semverRE.MatchString(v) {
		return v
	}
	return placeholderVersion
}

// goGet is the command line that adds the requirements floatKitchen left out.
func goGet(get []string) string { return "go get " + strings.Join(get, " ") }
