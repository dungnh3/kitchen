package main

import (
	"bytes"
	"flag"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.uber.org/goleak"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

var update = flag.Bool("update", false, "rewrite golden files")

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func checkGolden(t *testing.T, dir string, files scaffold.Files) {
	t.Helper()
	if *update {
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		for _, rel := range files.Paths() {
			fp := filepath.Join(dir, filepath.FromSlash(rel)+".golden")
			if err := os.MkdirAll(filepath.Dir(fp), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(fp, files[rel], 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	want := map[string]bool{}
	err := filepath.WalkDir(dir, func(fp string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, fp)
		rel = strings.TrimSuffix(filepath.ToSlash(rel), ".golden")
		want[rel] = true
		golden, err := os.ReadFile(fp) //nolint:gosec // testdata path
		if err != nil {
			return err
		}
		got, ok := files[rel]
		switch {
		case !ok:
			t.Errorf("%s: not generated", rel)
		case !bytes.Equal(got, golden):
			t.Errorf("%s differs from golden file (run with -update to accept):\n%s", rel, got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, rel := range files.Paths() {
		if !want[rel] {
			t.Errorf("%s: generated but has no golden file", rel)
		}
	}
}

// TestGeneratedProjectBuilds generates a project and runs go build, vet and
// test on it, using a go.work that replaces mcpkit and the kitchen modules
