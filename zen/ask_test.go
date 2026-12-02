package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

// scriptAsker answers questions by id, records the order they were asked
// in, and checks each answer the way the terminal would: against the
// options offered and the question's validator.
type scriptAsker struct {
	answers map[string]any
	asked   []string
	notes   []string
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

func (s *scriptAsker) confirm(_ context.Context, q question, v *bool) error {
	a, err := s.answer(q)
	if err != nil {
		return err
	}
	*v = a.(bool)
	return nil
}

func (s *scriptAsker) note(msg string) { s.notes = append(s.notes, msg) }

func TestAskService(t *testing.T) {
	base := map[string]any{
		"module": "github.com/acme/orders", "name": nil, "location": nil, "dir": nil, "description": nil,
		"db": nil, "with": []string{}, "auth": nil,
	}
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
	allAsked := []string{"module", "name", "location", "dir", "description", "db", "with", "auth"}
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
				if p.Name != "orders" || p.Dir != "orders" || p.DB != dbPostgres || p.Auth != authJWKS || p.Description != "" {
					t.Errorf("params = %+v", p)
				}
			},
		},
		{
			name: "flags skip their questions", flags: []string{"-db", "mysql", "-auth", "introspection", "-name", "shop"},
			answers:   base,
			wantAsked: []string{"module", "location", "dir", "description", "with"},
			check: func(t *testing.T, p serviceParams) {
				if p.DB != dbMySQL || p.Auth != authIntrospection || p.Name != "shop" {
					t.Errorf("params = %+v", p)
				}
			},
		},
		{
			name: "pubsub asks for the broker", answers: with("with", []string{withPubSub}, "pubsub", brokerKafka),
			wantAsked: []string{"module", "name", "location", "dir", "description", "db", "with", "pubsub", "auth"},
			check: func(t *testing.T, p serviceParams) {
				if p.Broker != brokerKafka {
					t.Errorf("broker = %q", p.Broker)
				}
			},
		},
		{
			name: "lease adds redis", answers: with("with", []string{withLease}),
			wantAsked: allAsked,
			check: func(t *testing.T, p serviceParams) {
				if !slices.Contains(p.With, withRedis) {
					t.Errorf("with = %v, want redis", p.With)
				}
			},
		},
		{
			name: "the current directory skips the directory name", answers: with("location", locationHere),
			wantAsked: []string{"module", "name", "location", "description", "db", "with", "auth"},
			check: func(t *testing.T, p serviceParams) {
				if p.Dir != "." {
					t.Errorf("dir = %q, want .", p.Dir)
				}
			},
		},
		{
			name: "a description is kept", answers: with("description", "Orders."), wantAsked: allAsked,
			check: func(t *testing.T, p serviceParams) {
				if p.Description != "Orders." {
					t.Errorf("description = %q", p.Description)
				}
			},
		},
		{
			name: "none means no features", answers: with("with", []string{withNone}), wantAsked: allAsked,
			check: func(t *testing.T, p serviceParams) {
				if len(p.With) != 0 {
					t.Errorf("with = %v, want none", p.With)
				}
			},
		},
		{name: "none stands alone", answers: with("with", []string{withNone, withRedis}), wantErr: "None cannot be combined"},
		{
			name: "no authentication", answers: with("auth", authNone), wantAsked: allAsked,
			check: func(t *testing.T, p serviceParams) {
				if !p.NoAuth() {
					t.Errorf("auth = %q, want none", p.Auth)
				}
			},
		},
		{
			name: "the current directory must be empty", answers: with("location", locationHere),
			setup: func(t *testing.T) {
				if err := os.WriteFile("go.mod", []byte("module x\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: "it has go.mod",
		},
		{name: "unknown location", answers: with("location", "elsewhere"), wantErr: "not offered"},
		{name: "outbox is not offered with mysql", answers: with("db", dbMySQL, "with", []string{withPubSub, withOutbox}), wantErr: "not offered"},
		{name: "jobs is not offered without a database", answers: with("db", dbNone, "with", []string{withJobs}), wantErr: "not offered"},
		{name: "outbox needs pubsub", answers: with("with", []string{withOutbox}), wantErr: "outbox needs pubsub"},
		{name: "webhooks needs jobs", answers: with("with", []string{withWebhooks}), wantErr: "webhooks needs jobs"},
		{name: "bad module", answers: with("module", "not a module"), wantErr: "-module"},
		{name: "bad name", answers: with("name", "Orders"), wantErr: "lower-case"},
		{name: "two-line description", answers: with("description", "a\nb"), wantErr: "one line"},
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

func TestAskMCP(t *testing.T) {
	t.Chdir(t.TempDir())
	p, err := parseMCPFlags(nil, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	a := &scriptAsker{answers: map[string]any{"module": "github.com/acme/mcp-notes", "name": "notes", "location": nil, "dir": nil, "description": nil}}
	if err := askMCP(t.Context(), a, &p); err != nil {
		t.Fatal(err)
	}
	if want := []string{"module", "name", "location", "dir", "description"}; !slices.Equal(a.asked, want) {
		t.Errorf("asked %v, want %v", a.asked, want)
	}
	if p.Name != "notes" || p.Dir != "mcp-notes" || p.Description != "" {
		t.Errorf("params = %+v", p.projectParams)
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
		{" ", nil, "must not be empty"},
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

// TestNewInteractive runs the commands with scripted answers: the last
// question decides whether anything is written.
func TestNewInteractive(t *testing.T) {
	mcp := map[string]any{"module": "github.com/acme/mcp-x", "name": nil, "location": nil, "dir": nil, "description": nil}
	tests := []struct {
		name     string
		args     []string
		answers  map[string]any
		confirm  any
		wantErr  error
		wantFile bool
	}{
		{"mcp confirmed", []string{"new", "mcp"}, mcp, true, nil, true},
		{"mcp declined", []string{"new", "mcp"}, mcp, false, errCanceled, false},
		{"module flag skips the questions", []string{"new", "mcp", "-module", "github.com/acme/mcp-x"}, nil, nil, nil, true},
		{"yes skips the questions", []string{"new", "mcp", "-yes", "-module", "github.com/acme/mcp-x"}, nil, nil, nil, true},
		{
			"service dry run does not confirm",
			[]string{"new", "service", "-dry-run", "-db", "none", "-auth", "jwks"},
			map[string]any{"module": "github.com/acme/orders", "name": nil, "location": nil, "dir": nil, "description": nil, "with": []string{}},
			nil, nil, false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			answers := map[string]any{}
			for k, v := range tt.answers {
				answers[k] = v
			}
			if tt.confirm != nil {
				answers["confirm"] = tt.confirm
			}
			a := &scriptAsker{answers: answers}
			var out bytes.Buffer
			var err error
			if tt.args[1] == "mcp" {
				err = newMCP(t.Context(), tt.args[2:], a, &out, &out)
			} else {
				err = newService(t.Context(), tt.args[2:], a, &out, &out)
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v\n%s", err, tt.wantErr, out.String())
			}
			_, statErr := os.Stat(filepath.Join(path0(tt.answers, tt.args), "go.mod"))
			if got := statErr == nil; got != tt.wantFile {
				t.Errorf("go.mod written = %v, want %v (asked %v)", got, tt.wantFile, a.asked)
			}
		})
	}
}

// path0 is the directory a test case writes to: the last element of the
// module, from the answers or from -module.
func path0(answers map[string]any, args []string) string {
	if m, ok := answers["module"].(string); ok {
		return filepath.Base(m)
	}
	return filepath.Base(args[slices.Index(args, "-module")+1])
}

func TestAddInteractive(t *testing.T) {
	tests := []struct {
		name      string
		svc       string
		args      []string
		answers   map[string]any
		wantAsked []string
		wantErr   string
		wantFile  string
	}{
		{
			name: "kind and name", svc: "service-events", args: nil,
			answers:   map[string]any{"kind": "job", "name": "cleanup", "every": "5m"},
			wantAsked: []string{"kind", "name", "every"}, wantFile: "internal/scheduler/cleanup_job.go",
		},
		{
			name: "name only", svc: "service-jobs", args: []string{"task"},
			answers:   map[string]any{"name": "send-email", "every": nil},
			wantAsked: []string{"name", "every"}, wantFile: "internal/scheduler/send_email_task.go",
		},
		{
			name: "flag skips its question", svc: "service-jobs", args: []string{"task", "-every", "1m"},
			answers:   map[string]any{"name": "send-email"},
			wantAsked: []string{"name"}, wantFile: "internal/scheduler/send_email_task.go",
		},
		{
			name: "domain plural", svc: "service-postgres", args: []string{"domain", "-no-generate"},
			answers:   map[string]any{"name": "person", "plural": "people"},
			wantAsked: []string{"name", "plural"}, wantFile: "internal/repository/postgres/person.go",
		},
		{
			name: "name given asks nothing", svc: "service-events", args: []string{"job", "cleanup"},
			answers: map[string]any{}, wantFile: "internal/scheduler/cleanup_job.go",
		},
		{
			name: "kinds follow the service", svc: "service-postgres", args: nil,
			answers: map[string]any{"kind": "consumer"}, wantAsked: []string{"kind"}, wantErr: "not offered",
		},
		{
			name: "bad name", svc: "service-postgres", args: []string{"client"},
			answers: map[string]any{"name": "Billing"}, wantAsked: []string{"name"}, wantErr: "lower-case",
		},
		{
			name: "bad every", svc: "service-jobs", args: []string{"task"},
			answers: map[string]any{"name": "send-email", "every": "500ms"}, wantAsked: []string{"name", "every"}, wantErr: "at least 1s",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := scaffold.Write(dir, renderSvc(t, serviceGoldenCases[tt.svc])); err != nil {
				t.Fatal(err)
			}
			t.Chdir(dir)
			a := &scriptAsker{answers: tt.answers}
			var out bytes.Buffer
			err := addCommand(t.Context(), tt.args, a, &out, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatalf("err = %v\n%s", err, out.String())
			}
			if !slices.Equal(a.asked, tt.wantAsked) {
				t.Errorf("asked %v, want %v", a.asked, tt.wantAsked)
			}
			if tt.wantFile != "" {
				if _, err := os.Stat(filepath.Join(dir, tt.wantFile)); err != nil {
					t.Errorf("%s not written: %v\n%s", tt.wantFile, err, out.String())
				}
			}
		})
	}
}

func TestAddDurationDefault(t *testing.T) {
	var name string
	every := time.Minute
	a := &scriptAsker{answers: map[string]any{"name": "cleanup", "every": nil}}
	if err := askAdd(t.Context(), a, "job", nil, &name, nil, &every); err != nil {
		t.Fatal(err)
	}
	if every != time.Minute {
		t.Errorf("every = %v, want the default 1m", every)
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
		p, err := parseMCPFlags([]string{"-module", "github.com/acme/mcp-x", "-dir", dir}, &bytes.Buffer{})
		if err != nil {
			t.Fatal(err)
		}
		p.applyDefaults()
		if err := p.validate(); err == nil || !strings.Contains(err.Error(), "spaces at its start or end") {
			t.Errorf("-dir %q: err = %v, want a spaces error", dir, err)
		}
	}
}
