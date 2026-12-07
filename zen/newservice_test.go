package main

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

var serviceGoldenCases = map[string]serviceParams{
	"service-postgres": {
		projectParams: projectParams{Module: "github.com/acme/orders", Description: "Order management.", KitchenVersion: defaultKitchenVersion},
		DB:            dbPostgres,
	},
	"service-nodb": {
		projectParams: projectParams{
			Module: "example.com/team/edge-gateway", Name: "edge-gw", KitchenVersion: defaultKitchenVersion,
		},
		DB: dbNone,
	},
	"service-events": {
		projectParams: projectParams{Module: "github.com/acme/billing", Description: "Billing.", KitchenVersion: defaultKitchenVersion},
		DB:            dbPostgres,
		With:          []string{withLease, withPubSub, withOutbox},
		Broker:        brokerGCP,
	},
	"service-kafka": {
		projectParams: projectParams{Module: "github.com/acme/notify", Description: "Notifications.", KitchenVersion: defaultKitchenVersion},
		DB:            dbNone,
		With:          []string{withPubSub},
		Broker:        brokerKafka,
	},
	"service-jobs": {
		projectParams: projectParams{Module: "github.com/acme/mailer", Description: "Mailer.", KitchenVersion: defaultKitchenVersion},
		DB:            dbPostgres,
		With:          []string{withJobs, withWebhooks},
	},
	"service-mysql": {
		projectParams: projectParams{Module: "github.com/acme/shop", Description: "Shop.", KitchenVersion: defaultKitchenVersion},
		DB:            dbMySQL,
		With:          []string{withCache, withJobs, withWebhooks},
	},
	"service-sqs": {
		projectParams: projectParams{Module: "github.com/acme/catalog", Description: "Catalog.", KitchenVersion: defaultKitchenVersion},
		DB:            dbPostgres,
		With:          []string{withRedis, withPubSub},
		Broker:        brokerSQS,
	},
}

func renderSvc(t *testing.T, p serviceParams) scaffold.Files {
	t.Helper()
	p.applyDefaults()
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
	files, err := renderService(p)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// TestServiceGolden compares the generated trees with testdata/golden/<case>.
// Run "go test -run Golden -update" after changing templates.
func TestServiceGolden(t *testing.T) {
	for name, p := range serviceGoldenCases {
		t.Run(name, func(t *testing.T) {
			checkGolden(t, filepath.Join("testdata", "golden", name), renderSvc(t, p))
		})
	}
}

// TestTemplatesHaveNoGoFiles: a plain .go file under templates/ would be
// compiled as a package of this module (with the generated project's
// imports), so Go sources must end in .go.tmpl.
func TestTemplatesHaveNoGoFiles(t *testing.T) {
	err := fs.WalkDir(templatesFS, "templates", func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".go") {
			t.Errorf("%s: rename to %s.tmpl", p, p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestServiceTreeByDB(t *testing.T) {
	pgFiles := renderSvc(t, serviceGoldenCases["service-postgres"])
	myFiles := renderSvc(t, serviceGoldenCases["service-mysql"])
	noDB := renderSvc(t, serviceGoldenCases["service-nodb"])
	for _, f := range []string{"migrations/00001_initdb.sql", "internal/repositories/repositories.go", "internal/repositories/postgres/postgres.go", "internal/must/postgres.go"} {
		if _, ok := pgFiles[f]; !ok {
			t.Errorf("postgres: %s not generated", f)
		}
		if _, ok := noDB[f]; ok {
			t.Errorf("-db none: %s generated", f)
		}
	}
	for _, f := range []string{"internal/repositories/mysql/mysql.go", "internal/must/mysql.go"} {
		if _, ok := myFiles[f]; !ok {
			t.Errorf("mysql: %s not generated", f)
		}
	}
	for _, f := range []string{"proto/orders_service.proto", "proto/orders_message.proto", "proto/orders_data.proto", "proto/orders_internal_service.proto", "proto/orders_internal_message.proto"} {
		if _, ok := pgFiles[f]; !ok {
			t.Errorf("%s not generated: %v", f, pgFiles.Paths())
		}
	}
	if _, ok := noDB["proto/edge_gw_service.proto"]; !ok {
		t.Errorf("proto/edge_gw_service.proto not generated: %v", noDB.Paths())
	}
}

// TestGeneratedServiceBuilds generates each service case, runs the same
// code generation as the CLI, then go build, vet, golangci-lint and buf
// lint. The kitchen modules are replaced with the local checkout because
// they are not all tagged yet. Skipped with -short or when modules cannot
// be downloaded.
func TestGeneratedServiceBuilds(t *testing.T) {
	if testing.Short() {
		t.Skip("slow: generates and builds services")
	}
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go not in PATH")
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	local := localKitchenModules(t, root)

	for name, p := range serviceGoldenCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p.applyDefaults()
			dir := filepath.Join(t.TempDir(), "proj")
			if err := scaffold.Write(dir, renderSvc(t, p)); err != nil {
				t.Fatal(err)
			}
			env := append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
			goCmd := func(args ...string) {
				t.Helper()
				cmd := exec.CommandContext(t.Context(), goBin, args...) //nolint:gosec // fixed go subcommands
				cmd.Dir, cmd.Env = dir, env
				out, err := cmd.CombinedOutput()
				if err != nil {
					skipOffline(t, out)
					t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, out)
				}
			}
			for mod, path := range local {
				goCmd("mod", "edit", "-replace", mod+"="+path)
			}
			var out bytes.Buffer
			if err := generateService(t.Context(), dir, env, nil, &out, &out); err != nil {
				skipOffline(t, out.Bytes())
				t.Fatalf("generate: %v\n%s", err, out.String())
			}
			for _, rel := range []string{"pb/" + p.Snake() + "_service.pb.go", "pb/" + p.Snake() + "_internal_service.pb.gw.go", "docs/" + p.Snake() + "_service.swagger.json", "go.sum"} {
				if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(rel))); err != nil {
					t.Fatalf("not generated: %v", err)
				}
			}
			goCmd("build", "./...")
			goCmd("vet", "./...")
			goCmd("run", "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@"+golangciLintVersion, "run", "--allow-parallel-runners", "./...")
			goCmd("run", "github.com/bufbuild/buf/cmd/buf@"+serviceVersions.Buf, "lint")
		})
	}
}

// localKitchenModules maps every kitchen module of the checkout at root to
// its directory.
func localKitchenModules(t *testing.T, root string) map[string]string {
	t.Helper()
	local := map[string]string{}
	err := filepath.WalkDir(root, func(fp string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "testdata" || d.Name() == "zen" || d.Name() == ".claude") {
			return filepath.SkipDir
		}
		if d.Name() != "go.mod" {
			return nil
		}
		dir := filepath.Dir(fp)
		rel, err := filepath.Rel(root, dir)
		if err != nil {
			return err
		}
		local[path.Join(kitchenPath, filepath.ToSlash(rel))] = dir
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := local[kitchenPath+"/pgx/gorm"]; !ok {
		t.Skip("kitchen checkout not found next to zen")
	}
	return local
}

func skipOffline(t *testing.T, out []byte) {
	t.Helper()
	if bytes.Contains(out, []byte("dial tcp")) || bytes.Contains(out, []byte("no such host")) {
		t.Skipf("modules unavailable offline: %s", out)
	}
}

func TestServiceValidate(t *testing.T) {
	ok := serviceParams{projectParams: projectParams{Module: "github.com/acme/orders", KitchenVersion: "v0.1.0"}, DB: dbPostgres}
	tests := []struct {
		name   string
		mutate func(*serviceParams)
		want   string
	}{
		{"ok", func(*serviceParams) {}, ""},
		{"no db", func(p *serviceParams) { p.DB = dbNone }, ""},
		{"mysql", func(p *serviceParams) { p.DB = dbMySQL }, ""},
		{"bad db", func(p *serviceParams) { p.DB = "sqlite" }, "-db"},
		{"outbox on mysql", func(p *serviceParams) { p.DB, p.With = dbMySQL, []string{withPubSub, withOutbox} }, "-with outbox needs"},
		{"missing module", func(p *serviceParams) { p.Module = "" }, "-module is required"},
		{"bad name", func(p *serviceParams) { p.Name = "Orders" }, "-name"},
		{"bad kitchen version", func(p *serviceParams) { p.KitchenVersion = "not a ref" }, "-kitchen-version"},
		{"kitchen branch", func(p *serviceParams) { p.KitchenVersion = "main" }, ""},
		{"events", func(p *serviceParams) { p.With = []string{withPubSub, withOutbox, withLease} }, ""},
		{"unknown feature", func(p *serviceParams) { p.With = []string{"sse"} }, "-with \"sse\""},
		{"outbox without pubsub", func(p *serviceParams) { p.With = []string{withOutbox} }, "-with outbox needs"},
		{"outbox without postgres", func(p *serviceParams) {
			p.DB, p.With = dbNone, []string{withPubSub, withOutbox}
		}, "-with outbox needs"},
		{"jobs on postgres", func(p *serviceParams) { p.With = []string{withJobs} }, ""},
		{"jobs on mysql", func(p *serviceParams) { p.DB, p.With = dbMySQL, []string{withJobs} }, ""},
		{"jobs without a database", func(p *serviceParams) { p.DB, p.With = dbNone, []string{withJobs} }, "-with jobs needs -db postgres or -db mysql"},
		{"webhooks without jobs", func(p *serviceParams) { p.With = []string{withWebhooks} }, "-with webhooks needs -with jobs"},
		{"bad broker", func(p *serviceParams) { p.With, p.Broker = []string{withPubSub}, "nats" }, "-pubsub"},
		{"broker without pubsub", func(p *serviceParams) { p.Broker, p.brokerSet = brokerKafka, true }, "-pubsub needs"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := ok
			tt.mutate(&p)
			p.applyDefaults()
			err := p.validate()
			if tt.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestRunServiceCLI(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	dryDir := filepath.Join(t.TempDir(), "dry")
	newArgs := []string{"new", "service", "-module", "github.com/acme/orders", "-dir", dir, "-no-generate", "-yes"}
	tests := []struct {
		name     string
		args     []string
		wantCode int
		wantOut  string
	}{
		{"create", newArgs, 0, "make buf_gen"},
		{"refuse non-empty dir", newArgs, 1, "not empty"},
		{"bad db", []string{"new", "service", "-module", "github.com/acme/x", "-db", "sqlite", "-yes"}, 1, "-db"},
		{"outbox without db", []string{"new", "service", "-module", "github.com/acme/x", "-db", "none", "-with", "pubsub,outbox", "-yes"}, 1, "-with outbox needs"},
		{"bad flag", []string{"new", "service", "-nope"}, 2, ""},
		{"help flag", []string{"new", "service", "-h"}, 0, "-no-generate"},
		{"dry run", []string{"new", "service", "-module", "github.com/acme/dry", "-dir", dryDir, "-dry-run", "-yes"}, 0, "deploy/docker/Dockerfile"},
		{"auth flag removed", []string{"new", "service", "-module", "github.com/acme/x", "-auth", "none", "-yes"}, 2, ""},
		{"mcp removed", []string{"new", "mcp", "-module", "github.com/acme/x"}, 1, "services only"},
	}
	for _, tt := range tests { // sequential: "refuse" depends on "create"
		var out bytes.Buffer
		code := run(t.Context(), tt.args, nil, &out, &out)
		if code != tt.wantCode {
			t.Errorf("%s: exit %d, want %d\n%s", tt.name, code, tt.wantCode, out.String())
		}
		if !strings.Contains(out.String(), tt.wantOut) {
			t.Errorf("%s: output %q lacks %q", tt.name, out.String(), tt.wantOut)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "proto", "orders_service.proto")); err != nil {
		t.Errorf("proto not generated: %v", err)
	}
	if _, err := os.Stat(dryDir); !os.IsNotExist(err) {
		t.Errorf("-dry-run created %s (err %v)", dryDir, err)
	}
}

// TestServiceFeatureMatrix renders every valid combination of database,
// features and broker: each must render and gofmt, and keep only its files.
func TestServiceFeatureMatrix(t *testing.T) {
	names := []string{withRedis, withCache, withLease, withPubSub, withOutbox, withJobs}
	for _, db := range []string{dbPostgres, dbMySQL, dbNone} {
		for mask := range 1 << len(names) {
			var with []string
			for i, n := range names {
				if mask&(1<<i) != 0 {
					with = append(with, n)
				}
			}
			for _, broker := range []string{brokerGCP, brokerKafka, brokerSQS} {
				p := serviceParams{
					projectParams: projectParams{Module: "example.com/x/svc", KitchenVersion: defaultKitchenVersion},
					DB:            db, With: with, Broker: broker,
				}
				p.applyDefaults()
				if p.validate() != nil {
					continue
				}
				files, err := renderService(p)
				if err != nil {
					t.Fatalf("%s %v %s: %v", db, with, broker, err)
				}
				_, hasWorker := files["cmd/server/worker.go"]
				_, hasBroker := files["internal/must/broker.go"]
				if hasWorker != p.Worker() || hasBroker != p.PubSub() {
					t.Errorf("%s %v %s: worker.go %v, broker.go %v", db, with, broker, hasWorker, hasBroker)
				}
				for rel, b := range files {
					if bytes.Contains(b, []byte("{%")) || bytes.Contains(b, []byte("%}")) {
						t.Errorf("%s %v %s: %s has template delimiters", db, with, broker, rel)
					}
				}
			}
		}
	}
}

func TestRedisFeaturesAddRedis(t *testing.T) {
	for _, f := range []string{withLease, withCache} {
		p := serviceParams{With: []string{f, f}}
		p.applyDefaults()
		if want := []string{f, withRedis}; !slices.Equal(p.With, want) {
			t.Errorf("-with %s: With = %v, want %v", f, p.With, want)
		}
	}
}

// TestJobsMigrationNumber: the jobs migration follows the outbox's, and is
// the second one without it.
func TestJobsMigrationNumber(t *testing.T) {
	for _, tt := range []struct {
		with []string
		want string
	}{
		{[]string{withJobs}, "migrations/00002_create_jobs.sql"},
		{[]string{withJobs, withPubSub, withOutbox}, "migrations/00003_create_jobs.sql"},
	} {
		p := serviceParams{
			projectParams: projectParams{Module: "example.com/x/svc", KitchenVersion: defaultKitchenVersion},
			DB:            dbPostgres, With: tt.with,
		}
		files := renderSvc(t, p)
		if _, ok := files[tt.want]; !ok {
			t.Errorf("-with %v: %s not generated; migrations: %v", tt.with, tt.want, files.Paths())
		}
	}
}
