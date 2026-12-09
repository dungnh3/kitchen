package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

// scriptAsker answers questions by id, records the order they were asked
// in, and checks each answer the way the terminal would: against the
// options offered and the question's validator.
type scriptAsker struct {
	answers map[string]any
	asked   []string
}

func (s *scriptAsker) answer(q question) (any, error) {
	s.asked = append(s.asked, q.id)
	a, ok := s.answers[q.id]
	if !ok {
		return nil, fmt.Errorf("unexpected question %q", q.id)
	}
	return a, nil
}

func (s *scriptAsker) offered(q question, v string) error {
	if !slices.ContainsFunc(q.options, func(o option) bool { return o.value == v }) {
		return fmt.Errorf("%s: %q is not offered", q.id, v)
	}
	return nil
}

func (s *scriptAsker) input(_ context.Context, q question, v *string) error {
	a, err := s.answer(q)
	if err != nil {
		return err
	}
	if a != nil { // nil keeps the default
		*v = a.(string)
	}
	if q.validate != nil {
		return q.validate(*v)
	}
	return nil
}

func (s *scriptAsker) choose(_ context.Context, q question, v *string) error {
	a, err := s.answer(q)
	if err != nil {
		return err
	}
	if a != nil {
		*v = a.(string)
	}
	if err := s.offered(q, *v); err != nil {
		return err
	}
	if q.validate != nil {
		return q.validate(*v)
	}
	return nil
}

func (s *scriptAsker) chooseMany(_ context.Context, q question, v *[]string) error {
	a, err := s.answer(q)
	if err != nil {
		return err
	}
	*v = a.([]string)
	for _, x := range *v {
		if err := s.offered(q, x); err != nil {
			return err
		}
	}
	if q.validateMany != nil {
		return q.validateMany(*v)
	}
	return nil
}

func TestAskService(t *testing.T) {
	base := map[string]any{"module": "github.com/acme/orders", "db": nil, "with": []string{}}
	with := func(kv ...any) map[string]any {
		m := map[string]any{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i].(string)] = kv[i+1]
		}
		return m
	}
	allAsked := []string{"module", "db", "with"}
	tests := []struct {
		name      string
		flags     []string
		answers   map[string]any
		wantAsked []string
		wantErr   string
		setup     func(*testing.T)
		check     func(*testing.T, serviceParams)
	}{
		{
			name: "defaults", answers: base, wantAsked: allAsked,
			check: func(t *testing.T, p serviceParams) {
				if p.Name != "orders" || p.Dir != "orders" || p.DB != dbPostgres || len(p.With) != 0 {
					t.Errorf("params = %+v", p)
				}
			},
		},
		{
			name: "flags skip their questions", flags: []string{"-db", "mysql", "-with", "redis"},
			answers: base, wantAsked: []string{"module"},
			check: func(t *testing.T, p serviceParams) {
				if p.DB != dbMySQL || !slices.Equal(p.With, []string{withRedis}) {
					t.Errorf("params = %+v", p)
				}
			},
		},
		{
			name: "-dir keeps its value", flags: []string{"-dir", "svc"}, answers: base, wantAsked: allAsked,
			check: func(t *testing.T, p serviceParams) {
				if p.Dir != "svc" || p.Name != "orders" {
					t.Errorf("params = %+v", p)
				}
			},
		},
		{
			name: "pubsub asks for the broker", answers: with("with", []string{withPubSub}, "pubsub", brokerKafka),
			wantAsked: []string{"module", "db", "with", "pubsub"},
			check: func(t *testing.T, p serviceParams) {
				if p.Broker != brokerKafka {
					t.Errorf("broker = %q", p.Broker)
				}
			},
		},
		{
			name: "the module's directory must be free", answers: base,
			setup: func(t *testing.T) {
				if err := scaffold.Write("orders", scaffold.Files{"a": []byte("x")}); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "not empty",
		},
		{name: "jobs is not offered without a database", answers: with("db", dbNone, "with", []string{withJobs}), wantErr: "not offered"},
		{name: "removed features are not offered", answers: with("with", []string{"outbox"}), wantErr: "not offered"},
		{name: "bad module", answers: with("module", "not a module"), wantErr: "-module"},
		{name: "the module names the service", answers: with("module", "github.com/acme/Orders"), wantErr: "lower-case"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			if tt.setup != nil {
				tt.setup(t)
			}
			p, err := parseServiceFlags(tt.flags, &bytes.Buffer{})
			if err != nil {
				t.Fatal(err)
			}
			a := &scriptAsker{answers: tt.answers}
			err = askService(t.Context(), a, &p)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(a.asked, tt.wantAsked) {
				t.Errorf("asked %v, want %v", a.asked, tt.wantAsked)
			}
			p.applyDefaults()
			if err := p.validate(); err != nil {
				t.Errorf("validate: %v", err)
			}
			if tt.check != nil {
				tt.check(t, p)
			}
		})
	}
}

func TestValidateDir(t *testing.T) {
	dir := t.TempDir()
	full := filepath.Join(dir, "full")
	if err := scaffold.Write(full, scaffold.Files{"a": []byte("x")}); err != nil {
		t.Fatal(err)
	}
	// A directory that only holds .git or IDE folders is usable.
	gitOnly := filepath.Join(dir, "repo")
	for _, name := range []string{".git", ".idea", ".vscode"} {
		if err := os.MkdirAll(filepath.Join(gitOnly, name), 0o755); err != nil { //nolint:gosec // test temp dir
			t.Fatal(err)
		}
	}
	tests := []struct {
		dir     string
		wantErr error
		want    string
	}{
		{filepath.Join(dir, "new"), nil, ""},
		{dir + "/empty-later", nil, ""},
		{full, scaffold.ErrNotEmpty, "not empty"},
		{filepath.Join(full, "a"), nil, "is a file"},
		{" ", nil, "spaces at its start or end"},
		{gitOnly, nil, ""},
		{filepath.Join(dir, "new") + " ", nil, "spaces at its start or end"},
		{" " + filepath.Join(dir, "new"), nil, "spaces at its start or end"},
	}
	for _, tt := range tests {
		err := validateDir(tt.dir)
		if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("validateDir(%q) = %v, want %q", tt.dir, err, tt.want)
		}
		if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
			t.Errorf("validateDir(%q) = %v, want %v", tt.dir, err, tt.wantErr)
		}
	}
}

// TestNewInteractive: the answers alone are enough to write the project,
// with no confirmation question.
func TestNewInteractive(t *testing.T) {
	t.Chdir(t.TempDir())
	a := &scriptAsker{answers: map[string]any{"module": "github.com/acme/orders", "db": dbNone, "with": []string{}}}
	gen := func(context.Context, string, []string, []string, io.Writer, io.Writer) error { return nil }
	var out bytes.Buffer
	if err := newService(t.Context(), nil, a, gen, &out, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if _, err := os.Stat(filepath.Join("orders", "go.mod")); err != nil {
		t.Errorf("go.mod not written (asked %v): %v", a.asked, err)
	}
}

// TestTrimmedValidator: the validator sees the answer without the spaces
// around it, and a nil validator accepts everything.
func TestTrimmedValidator(t *testing.T) {
	var got string
	v := trimmedValidator(func(s string) error { got = s; return errors.New("seen") })
	tests := []struct{ in, want string }{
		{"orders", "orders"},
		{"orders ", "orders"},
		{"  github.com/acme/orders\t", "github.com/acme/orders"},
		{"   ", ""},
	}
	for _, tt := range tests {
		if err := v(tt.in); err == nil || got != tt.want {
			t.Errorf("validator(%q) saw %q (err %v), want %q", tt.in, got, err, tt.want)
		}
	}
	if err := trimmedValidator(nil)("anything "); err != nil {
		t.Errorf("nil validator: %v", err)
	}
}

// TestValidateRefusesDirWithSpaces: the flag path refuses a -dir with
// spaces at its ends instead of creating a directory named like that.
func TestValidateRefusesDirWithSpaces(t *testing.T) {
	for _, dir := range []string{"orders ", " orders", "orders\t"} {
		p, err := parseServiceFlags([]string{"-module", "github.com/acme/orders", "-dir", dir}, &bytes.Buffer{})
		if err != nil {
			t.Fatal(err)
		}
		p.applyDefaults()
		if err := p.validate(); err == nil || !strings.Contains(err.Error(), "spaces at its start or end") {
			t.Errorf("-dir %q: err = %v, want a spaces error", dir, err)
		}
	}
}
