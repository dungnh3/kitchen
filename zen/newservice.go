package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/dungnh3/kitchen/zen/internal/scaffold"
)

// serviceVersions are the dependency and tool versions written into
// generated services. Bump them together with the golden files
// (go test ./... -update) and keep the library versions in line with the
// kitchen modules, so "go mod tidy" does not have to move them.
var serviceVersions = struct {
	Buf, Goose, Mockery                      string
	Protobuf, GRPC, ProtocGenGoGRPC, Gateway string
	GenprotoAPI                              string
	Gorm, Pgx, Viper, Mapstructure           string
	Prometheus, XText, Redis                 string
	GCPPubSub, FranzGo                       string
	AWS, AWSConfig, SQS                      string
}{
	Buf:             "v1.75.0",
	Goose:           "v3.30.2",
	Mockery:         "v2.53.8",
	Protobuf:        "v1.36.12",
	GRPC:            "v1.85.0",
	ProtocGenGoGRPC: "v1.6.2",
	Gateway:         "v2.34.0",
	GenprotoAPI:     "v0.0.0-20261110000943-09e21b237f2c",
	Gorm:            "v1.31.2",
	Pgx:             "v5.13.0",
	Viper:           "v1.21.0",
	Mapstructure:    "v2.5.0",
	Prometheus:      "v1.25.0",
	XText:           "v0.44.0",
	Redis:           "v9.23.0",
	GCPPubSub:       "v2.9.0",
	FranzGo:         "v1.22.3",
	AWS:             "v1.48.0",
	AWSConfig:       "v1.33.21",
	SQS:             "v1.53.0",
}

// localImages are the images of the local dependencies in compose.yaml.
var localImages = struct {
	Postgres, MySQL, Redis, PubSubEmulator, Kafka, SQS string
}{
	Postgres:       "postgres:18-alpine",
	MySQL:          "mysql:8.4",
	Redis:          "redis:8.6-alpine",
	PubSubEmulator: "gcr.io/google.com/cloudsdktool/google-cloud-cli:555.0.0-emulators",
	Kafka:          "apache/kafka:4.2.0",
	SQS:            "softwaremill/elasticmq-native:1.7.0",
}

// Databases.
const (
	dbPostgres = "postgres"
	dbMySQL    = "mysql"
	dbNone     = "none"
)

// Optional features (-with). Each one wires one canonical kitchen package
// and adds a small example.
const (
	withRedis    = "redis"
	withCache    = "cache"
	withLease    = "lease"
	withPubSub   = "pubsub"
	withOutbox   = "outbox"
	withJobs     = "jobs"
	withWebhooks = "webhooks"
)

// features lists the -with values in the order they are shown.
var features = []struct{ name, desc string }{
	{withRedis, "Redis client (redisx): shared rate limits and introspection cache"},
	{withCache, "Redis cache (cache) in internal/cache; adds redis"},
	{withLease, "Leader-elected periodic job in the worker (lease on Redis); adds redis"},
	{withPubSub, "Events: Greetings publishes GreetingSent, the worker consumes it (pubsub)"},
	{withOutbox, "Transactional outbox and relay (pubsub/outbox/pgx); needs postgres and pubsub"},
	{withJobs, "Background tasks in the database, run by the worker (jobs); needs postgres or mysql"},
	{withWebhooks, "Webhooks sent to customers' endpoints (webhook/delivery); needs jobs"},
}

// Message brokers (-pubsub).
const (
	brokerGCP   = "gcp"
	brokerKafka = "kafka"
	brokerSQS   = "sqs"
)

// snakeDir is the placeholder in template file names that becomes the
// snake_case name of the service.
const snakeDir = "_snake_"

type serviceParams struct {
	projectParams
	DB         string
	NoGenerate bool
	DryRun     bool
	// With lists the optional features, sorted and without duplicates
	// after applyDefaults.
	With []string
	// Broker is the message broker; templates use it only with PubSub.
	Broker string
	// brokerSet records an explicit -pubsub flag.
	brokerSet bool
}

// Postgres reports whether the service uses PostgreSQL.
func (p serviceParams) Postgres() bool { return p.DB == dbPostgres }

// MySQL reports whether the service uses MySQL.
func (p serviceParams) MySQL() bool { return p.DB == dbMySQL }

// SQL reports whether the service has a database, repositories and
// migrations.
func (p serviceParams) SQL() bool { return p.Postgres() || p.MySQL() }

// StoreDir is the config key and the repository package of the database.
func (p serviceParams) StoreDir() string {
	if p.MySQL() {
		return "mysql"
	}
	return "postgres"
}

// DBName names the database in Go identifiers; DBTitle in prose.
func (p serviceParams) DBName() string {
	if p.MySQL() {
		return "MySQL"
	}
	return "Postgres"
}

func (p serviceParams) DBTitle() string {
	if p.MySQL() {
		return "MySQL"
	}
	return "PostgreSQL"
}

// DBKey is the config key of the primary database.
func (p serviceParams) DBKey() string { return p.StoreDir() }

// GormPkg and GormAlias are the kitchen gorm adapter of the database and
// its import name.
func (p serviceParams) GormPkg() string {
	if p.MySQL() {
		return "mysqlx/gorm"
	}
	return "pgx/gorm"
}

func (p serviceParams) GormAlias() string {
	if p.MySQL() {
		return "mysqlxgorm"
	}
	return "pgxgorm"
}

// GooseDialect is the goose driver name of the database.
func (p serviceParams) GooseDialect() string { return p.StoreDir() }

// JobsDir is the kitchen jobs driver of the database.
func (p serviceParams) JobsDir() string {
	if p.MySQL() {
		return "mysql"
	}
	return "pgx"
}

// Snake is the name with dashes turned into underscores: the proto package
// (without ".v1"), the proto file prefix and the local database name.
func (p serviceParams) Snake() string { return strings.ReplaceAll(p.Name, "-", "_") }

// Pascal is the name in PascalCase: the prefix of the proto services.
func (p serviceParams) Pascal() string {
	var b strings.Builder
	for part := range strings.SplitSeq(p.Name, "-") {
		if part != "" {
			b.WriteString(strings.ToUpper(part[:1]) + part[1:])
		}
	}
	return b.String()
}

// Has reports whether feature f is enabled.
func (p serviceParams) Has(f string) bool { return slices.Contains(p.With, f) }

// Redis reports whether the service opens a Redis client.
func (p serviceParams) Redis() bool { return p.Has(withRedis) }

// Cache reports whether the service has internal/cache.
func (p serviceParams) Cache() bool { return p.Has(withCache) }

// Lease reports whether the worker runs leader-elected jobs.
func (p serviceParams) Lease() bool { return p.Has(withLease) }

// PubSub reports whether the service publishes and consumes events.
func (p serviceParams) PubSub() bool { return p.Has(withPubSub) }

// Jobs reports whether the service has background tasks in its database.
func (p serviceParams) Jobs() bool { return p.Has(withJobs) }

// Webhooks reports whether the worker sends webhooks.
func (p serviceParams) Webhooks() bool { return p.Has(withWebhooks) }

// Outbox reports whether events go through the transactional outbox.
func (p serviceParams) Outbox() bool { return p.Has(withOutbox) }

// GCP, Kafka and SQS report whether the service publishes and consumes
// through that broker.
func (p serviceParams) GCP() bool   { return p.PubSub() && p.Broker == brokerGCP }
func (p serviceParams) Kafka() bool { return p.PubSub() && p.Broker == brokerKafka }
func (p serviceParams) SQS() bool   { return p.PubSub() && p.Broker == brokerSQS }

// Scheduler reports whether the service has internal/scheduler.
func (p serviceParams) Scheduler() bool { return p.Lease() || p.Jobs() }

// Worker reports whether the service has a "worker" command.
func (p serviceParams) Worker() bool { return p.PubSub() || p.Lease() || p.Jobs() }

// KitchenModules are the kitchen modules the service requires, for "make
// tools".
func (p serviceParams) KitchenModules() []string {
	mods := []string{"", "auth", "otelx/prometheus", "otelx/sdk", p.GormPkg()}
	if !p.SQL() {
		mods = mods[:4]
	}
	if p.Jobs() {
		mods = append(mods, "jobs/"+p.JobsDir())
	}
	if p.Lease() {
		mods = append(mods, "lease/redis")
	}
	if p.PubSub() {
		mods = append(mods, "pubsub/"+p.Broker)
	}
	if p.Outbox() {
		mods = append(mods, "pubsub/outbox/pgx")
	}
	if p.Redis() {
		mods = append(mods, "ratelimit/redis")
	}
	for i, m := range mods {
		mods[i] = path.Join(kitchenPath, m)
	}
	return mods
}

type serviceTemplateData struct {
	serviceParams
	// KitchenRef is the -kitchen-version as given (a release or a branch);
	// KitchenVersion is a release or the placeholder.
	KitchenRef          string
	Versions            any
	GoDirective         string
	GoImage             string
	RuntimeImage        string
	Images              any
	GolangciLintVersion string
}

// newService runs "zen new service". ask is nil without a terminal; with
// one, a missing -module (and no -yes) starts the questions.
func newService(ctx context.Context, args []string, ask asker, stdout, stderr io.Writer) error {
	p, err := parseServiceFlags(args, stderr)
	if err != nil {
		return err
	}
	interactive := ask != nil && p.Module == "" && !p.Yes
	if interactive {
		if err := askService(ctx, ask, &p); err != nil {
			return err
		}
	}
	p.applyDefaults()
	if err := p.validate(); err != nil {
		return err
	}
	if interactive && !p.DryRun {
		if err := confirmCreate(ctx, ask, p.Dir); err != nil {
			return err
		}
	}
	files, get, err := renderServiceRefs(p)
	if err != nil {
		return err
	}
	if p.DryRun {
		_, _ = fmt.Fprintf(stdout, "Would create %s (%d files):\n", p.Dir, len(files))
		for _, rel := range files.Paths() {
			_, _ = fmt.Fprintf(stdout, "  %s\n", rel)
		}
		return nil
	}
	if err := scaffold.Write(p.Dir, files); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "Created %s (%d files).\n", p.Dir, len(files))
	manual := "  go mod tidy -e\n  make buf_gen\n  go mod tidy\n"
	if len(get) > 0 {
		manual = "  " + goGet(get) + "\n" + manual
	}
	if p.NoGenerate {
		_, _ = fmt.Fprintf(stdout, "\nNext steps:\n%s%s%s", cdStep(p.Dir), manual, runSteps(p))
		return nil
	}
	_, _ = fmt.Fprintln(stdout, "Generating code (this downloads modules and buf on the first run)...")
	if err := generateService(ctx, p.Dir, nil, get, stdout, stderr); err != nil {
		return fmt.Errorf("%w\nThe project is in %s; finish it by hand:\n%s%s", err, p.Dir, cdStep(p.Dir), manual)
	}
	_, _ = fmt.Fprintf(stdout, "\nNext steps:\n%s%s", cdStep(p.Dir), runSteps(p))
	return nil
}

// runSteps are the commands that run the new service locally.
func runSteps(p serviceParams) string {
	s := "  make init-db\n"
	if p.SQL() {
		s += "  make migrate-up\n"
	}
	return s + "  make run\n"
}

// generateService resolves the modules, runs buf and tidies go.mod in dir.
// get, when not empty, lists the module@ref arguments of a first "go get":
// the kitchen modules that point at a branch or a commit. env, when non-nil,
// replaces the environment of the commands. The HTML API docs (make
// swagger_gen) need redocly and are not rendered here.
func generateService(ctx context.Context, dir string, env []string, get []string, stdout, stderr io.Writer) error {
	var steps [][]string
	if len(get) > 0 {
		steps = append(steps, append([]string{"go", "get"}, get...))
	}
	steps = append(steps, [][]string{
		// -e: the packages under pb/ do not exist yet.
		{"go", "mod", "tidy", "-e"},
		{"go", "run", "github.com/bufbuild/buf/cmd/buf@" + serviceVersions.Buf, "generate"},
		{"go", "mod", "tidy"},
	}...)
	for _, s := range steps {
		_, _ = fmt.Fprintf(stdout, "  %s\n", strings.Join(s, " "))
		cmd := exec.CommandContext(ctx, s[0], s[1:]...) //nolint:gosec // fixed commands
		cmd.Dir = dir
		cmd.Env = env
		cmd.Stdout, cmd.Stderr = stdout, stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("%s: %w", strings.Join(s, " "), err)
		}
	}
	return nil
}

func parseServiceFlags(args []string, stderr io.Writer) (serviceParams, error) {
	var p serviceParams
	fs := flag.NewFlagSet("zen new service", flag.ContinueOnError)
	fs.SetOutput(stderr)
	p.addFlags(fs, "github.com/acme/orders", "service name, used for the proto package and telemetry")
	fs.StringVar(&p.DB, "db", dbPostgres, `database: "postgres" or "mysql" (gorm on kitchen pgx/mysqlx, read replicas, goose migrations), or "none"`)
	fs.BoolVar(&p.NoGenerate, "no-generate", false, "do not run go mod tidy and buf generate after writing the project")
	fs.BoolVar(&p.DryRun, "dry-run", false, "list the files that would be generated; write nothing")
	fs.Func("with", "comma-separated optional features: "+featureNames(), func(v string) error {
		for f := range strings.SplitSeq(v, ",") {
			if f = strings.TrimSpace(f); f != "" {
				p.With = append(p.With, f)
			}
		}
		return nil
	})
	fs.StringVar(&p.Broker, "pubsub", brokerGCP, `message broker with -with pubsub: "gcp", "kafka" or "sqs"`)
	if err := parseFlags(fs, args); err != nil {
		return p, err
	}
	p.set = setFlags(fs)
	p.brokerSet = p.set["pubsub"]
	return p, nil
}

func featureNames() string {
	names := make([]string, len(features))
	for i, f := range features {
		names[i] = f.name
	}
	return strings.Join(names, ", ")
}

func (p *serviceParams) applyDefaults() {
	p.projectParams.applyDefaults()
	// A lease and the cache live in Redis.
	if (p.Lease() || p.Cache()) && !p.Redis() {
		p.With = append(p.With, withRedis)
	}
	slices.Sort(p.With)
	p.With = slices.Compact(p.With)
	if p.Broker == "" {
		p.Broker = brokerGCP
	}
}

func (p *serviceParams) validate() error {
	errs := p.projectParams.validate()
	switch p.DB {
	case dbPostgres, dbMySQL, dbNone:
	default:
		errs = append(errs, fmt.Errorf("-db %q: want %q, %q or %q", p.DB, dbPostgres, dbMySQL, dbNone))
	}
	for _, f := range p.With {
		if !slices.ContainsFunc(features, func(x struct{ name, desc string }) bool { return x.name == f }) {
			errs = append(errs, fmt.Errorf("-with %q: want one of %s", f, featureNames()))
		}
	}
	if p.Outbox() && (!p.Postgres() || !p.PubSub()) {
		errs = append(errs, errors.New("-with outbox needs -db postgres and -with pubsub"))
	}
	if p.Jobs() && !p.SQL() {
		errs = append(errs, errors.New("-with jobs needs -db postgres or -db mysql"))
	}
	if p.Webhooks() && !p.Jobs() {
		errs = append(errs, errors.New("-with webhooks needs -with jobs"))
	}
	switch p.Broker {
	case brokerGCP, brokerKafka, brokerSQS:
	default:
		errs = append(errs, fmt.Errorf("-pubsub %q: want %q, %q or %q", p.Broker, brokerGCP, brokerKafka, brokerSQS))
	}
	if p.brokerSet && !p.PubSub() {
		errs = append(errs, errors.New("-pubsub needs -with pubsub"))
	}
	return errors.Join(errs...)
}

// fileRules lists template paths (or directory prefixes ending in "/")
// that are generated only when keep returns true.
var fileRules = []struct {
	paths []string
	keep  func(serviceParams) bool
}{
	{[]string{"migrations/", "internal/repositories/", "internal/must/postgres.go", "internal/must/mysql.go"}, serviceParams.SQL},
	{[]string{"internal/must/postgres.go"}, serviceParams.Postgres},
	{[]string{"internal/must/mysql.go"}, serviceParams.MySQL},
	{[]string{"migrations/00002_create_outbox.sql"}, serviceParams.Outbox},
	{[]string{"migrations/00003_create_jobs.sql", "internal/must/jobs.go", "internal/scheduler/tasks.go", "internal/scheduler/heartbeat_task.go"}, serviceParams.Jobs},
	{[]string{"internal/scheduler/jobs.go", "internal/scheduler/heartbeat_job.go"}, serviceParams.Lease},
	{[]string{"internal/scheduler/"}, serviceParams.Scheduler},
	{[]string{"internal/must/redis.go"}, serviceParams.Redis},
	{[]string{"internal/cache/"}, serviceParams.Cache},
	{[]string{"internal/consumers/", "internal/models/greeting_sent.go"}, serviceParams.PubSub},
	{[]string{"internal/must/broker_gcp.go"}, serviceParams.GCP},
	{[]string{"internal/must/broker_kafka.go"}, serviceParams.Kafka},
	{[]string{"internal/must/broker_sqs.go"}, serviceParams.SQS},
	{[]string{"internal/webhooks/"}, serviceParams.Webhooks},
	{[]string{"cmd/server/worker.go"}, serviceParams.Worker},
}

func keepFile(p serviceParams, rel string) bool {
	for _, r := range fileRules {
		if matchesAny(rel, r.paths) && !r.keep(p) {
			return false
		}
	}
	return true
}

func renderService(p serviceParams) (scaffold.Files, error) {
	files, _, err := renderServiceRefs(p)
	return files, err
}

// renderServiceRefs renders the project. The kitchen requirements whose
// version is a branch or a commit are left out of go.mod and returned as "go
// get" arguments.
func renderServiceRefs(p serviceParams) (scaffold.Files, []string, error) {
	tp := p
	tp.KitchenVersion = releaseOr(p.KitchenVersion)
	files, err := scaffold.Render(templatesFS, "templates/service", serviceTemplateData{
		serviceParams:       tp,
		KitchenRef:          p.KitchenVersion,
		Versions:            serviceVersions,
		GoDirective:         goDirective,
		GoImage:             goImage,
		RuntimeImage:        runtimeImage,
		Images:              localImages,
		GolangciLintVersion: golangciLintVersion,
	})
	if err != nil {
		return nil, nil, err
	}
	out := scaffold.Files{}
	for rel, b := range files {
		if !keepFile(p, rel) {
			continue
		}
		out[servicePath(p, rel)] = b
	}
	get, err := floatKitchen(out, p.Module, func(string) string { return p.KitchenVersion })
	return out, get, err
}

// servicePath maps a template path to the path in the project.
func servicePath(p serviceParams, rel string) string {
	switch {
	case rel == "migrations/00003_create_jobs.sql" && !p.Outbox():
		// The jobs migration follows the outbox's; without an outbox it is
		// the second one.
		return "migrations/00002_create_jobs.sql"
	case strings.HasPrefix(rel, "internal/must/broker_"):
		// One broker file is kept; it is always broker.go.
		return "internal/must/broker.go"
	case strings.HasPrefix(rel, "internal/repositories/postgres/"):
		// One repository package: postgres/ or mysql/.
		return path.Join("internal/repositories", p.StoreDir(), p.StoreDir()+".go")
	}
	return strings.ReplaceAll(rel, snakeDir, p.Snake())
}

func matchesAny(rel string, patterns []string) bool {
	for _, pat := range patterns {
		if rel == pat || strings.HasSuffix(pat, "/") && strings.HasPrefix(rel, pat) {
			return true
		}
	}
	return false
}

// askService asks, one at a time, for the values not given as flags. A
// question that depends on an earlier answer is asked only when it applies,
// and the features list offers only what the chosen database supports.
func askService(ctx context.Context, a asker, p *serviceParams) error {
	if err := p.askProject(ctx, a, "github.com/acme/orders", "Service name"); err != nil {
		return err
	}
	if !p.set["db"] {
		if err := a.choose(ctx, question{id: "db", title: "Database", options: []option{
			{"PostgreSQL (gorm on kitchen pgx, goose migrations)", dbPostgres},
			{"MySQL (gorm on kitchen mysqlx, goose migrations)", dbMySQL},
			{"None", dbNone},
		}}, &p.DB); err != nil {
			return err
		}
	}
	if !p.set["with"] {
		if err := a.chooseMany(ctx, question{
			id: "with", title: "Optional features",
			help:         "Each one wires a kitchen package. Space toggles, enter confirms. Pick None, or nothing, for no features.",
			options:      append([]option{{"None: no optional features", withNone}}, featureOptions(p.DB)...),
			validateMany: validateFeatureAnswer,
		}, &p.With); err != nil {
			return err
		}
		p.With = slices.DeleteFunc(p.With, func(f string) bool { return f == withNone })
		if (slices.Contains(p.With, withLease) || slices.Contains(p.With, withCache)) && !slices.Contains(p.With, withRedis) {
			p.With = append(p.With, withRedis)
			a.note("redis added: lease and cache keep their state in Redis")
		}
	}
	if slices.Contains(p.With, withPubSub) && !p.set["pubsub"] {
		if err := a.choose(ctx, question{id: "pubsub", title: "Message broker", options: []option{
			{"Google Cloud Pub/Sub", brokerGCP},
			{"Kafka", brokerKafka},
			{"Amazon SQS", brokerSQS},
		}}, &p.Broker); err != nil {
			return err
		}
	}
	return nil
}

// withNone is the survey's "no optional features" entry; it is never a
// feature of its own.
const withNone = "none"

// validateFeatureAnswer checks the answer of the features question: None
// stands alone, and the others must fit together.
func validateFeatureAnswer(with []string) error {
	if slices.Contains(with, withNone) {
		if len(with) > 1 {
			return errors.New(`"None" cannot be combined with other features`)
		}
		return nil
	}
	return validateFeatures(with)
}

// cdStep is the "cd" line of the next steps; there is none when the project
// was generated into the current directory.
func cdStep(dir string) string {
	if filepath.Clean(dir) == "." {
		return ""
	}
	return fmt.Sprintf("  cd %s\n", dir)
}

// featureOptions lists the features the database supports: outbox needs
// PostgreSQL; jobs and webhooks need a SQL database.
func featureOptions(db string) []option {
	var opts []option
	for _, f := range features {
		switch f.name {
		case withOutbox:
			if db != dbPostgres {
				continue
			}
		case withJobs, withWebhooks:
			if db != dbPostgres && db != dbMySQL {
				continue
			}
		}
		opts = append(opts, option{f.name + ": " + f.desc, f.name})
	}
	return opts
}

// validateFeatures checks the dependencies between the chosen features.
func validateFeatures(with []string) error {
	if slices.Contains(with, withOutbox) && !slices.Contains(with, withPubSub) {
		return errors.New("outbox needs pubsub")
	}
	if slices.Contains(with, withWebhooks) && !slices.Contains(with, withJobs) {
		return errors.New("webhooks needs jobs")
	}
	return nil
}
