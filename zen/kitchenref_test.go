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
		"github.com/dungnh3/kitchen/otelx/prometheus@main", "github.com/dungnh3/kitchen/otelx/sdk@main",
		"github.com/dungnh3/kitchen/pgx/gorm@main", "github.com/dungnh3/kitchen/ratelimit/redis@main",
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
