package main

import (
	"bytes"
	"slices"
	"strings"
	"testing"
)

func TestValidateVersion(t *testing.T) {
	for v, ok := range map[string]bool{
		"v0.1.0": true, "v1.2.3-rc.1": true, "main": true, "master": true,
		"feature/x": true, "0123456789abcdef": true,
		"": false, "not a ref": false, "-main": false, "main;rm": false,
	} {
		if err := validateVersion("-kitchen-version", v); (err == nil) != ok {
			t.Errorf("validateVersion(%q) = %v, want ok=%v", v, err, ok)
		}
	}
}

// TestServiceFollowsBranch: with a branch, go.mod holds no kitchen
// requirement (go get adds them as pseudo-versions) and the other
// requirements stay.
func TestServiceFollowsBranch(t *testing.T) {
	// A CLI built from a checkout is not a release: the project then runs
	// "zen check" at the branch too.
	old := cliVersion
	cliVersion = func() string { return "(devel)" }
	defer func() { cliVersion = old }()
	p := serviceParams{
		projectParams: projectParams{Module: "example.com/x/svc", KitchenVersion: "main"},
		DB:            dbPostgres, With: []string{withLease},
	}
	p.applyDefaults()
	files, get, err := renderServiceRefs(p)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"github.com/dungnh3/kitchen/auth@main", "github.com/dungnh3/kitchen/lease/redis@main",
		"github.com/dungnh3/kitchen/migrate@main", "github.com/dungnh3/kitchen/otelx/prometheus@main",
		"github.com/dungnh3/kitchen/otelx/sdk@main", "github.com/dungnh3/kitchen/ratelimit/redis@main",
		"github.com/dungnh3/kitchen@main",
	}
	if !slices.Equal(get, want) {
		t.Errorf("go get arguments = %v, want %v", get, want)
	}
	mod := string(files["go.mod"])
	if strings.Contains(mod, "dungnh3/kitchen") {
		t.Errorf("go.mod still has kitchen requirements:\n%s", mod)
	}
	if !strings.Contains(mod, "github.com/jackc/pgx/v5") || !strings.Contains(mod, "tool (") {
		t.Errorf("go.mod lost its other requirements:\n%s", mod)
	}
	if mk := string(files["Makefile"]); !strings.Contains(mk, "kitchen/zen@main") {
		t.Errorf("Makefile does not run zen@main:\n%s", mk)
	}
	if m := string(files[manifestFile]); !strings.Contains(m, "kitchen_version: main") {
		t.Errorf("manifest does not record the branch:\n%s", m)
	}
}

// TestServiceFollowsRelease: a release stays in go.mod.
func TestServiceFollowsRelease(t *testing.T) {
	p := serviceParams{projectParams: projectParams{Module: "example.com/x/svc", KitchenVersion: "v0.1.0"}, DB: dbNone}
	p.applyDefaults()
	files, get, err := renderServiceRefs(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(get) != 0 || !bytes.Contains(files["go.mod"], []byte("github.com/dungnh3/kitchen v0.1.0")) {
		t.Errorf("get = %v; go.mod:\n%s", get, files["go.mod"])
	}
}

// TestMCPFollowsBranch: each of -kitchen-version and -mcpkit-version decides
// for its own modules.
func TestMCPFollowsBranch(t *testing.T) {
	tests := []struct {
		name, kitchen, mcpkit string
		want                  []string
	}{
		{"both", "main", "main", []string{"github.com/dungnh3/kitchen/mcpkit@main", "github.com/dungnh3/kitchen/otelx/sdk@main", "github.com/dungnh3/kitchen@main"}},
		{"mcpkit only", "v0.1.0", "main", []string{"github.com/dungnh3/kitchen/mcpkit@main"}},
		{"kitchen only", "main", "v0.1.0", []string{"github.com/dungnh3/kitchen/otelx/sdk@main", "github.com/dungnh3/kitchen@main"}},
		{"releases", "v0.1.0", "v0.1.0", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := mcpParams{projectParams: projectParams{Module: "example.com/x/mcp", KitchenVersion: tt.kitchen}, MCPKitVersion: tt.mcpkit}
			p.applyDefaults()
			_, get, err := renderMCPRefs(p)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(get, tt.want) {
				t.Errorf("go get arguments = %v, want %v", get, tt.want)
			}
		})
	}
}
