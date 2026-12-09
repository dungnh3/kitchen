package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestGeneratedServiceRuns runs every golden case for real. It generates
// the service and adds what a team adds first (e2eEdit): a Ping method on
// both services, and a subscriber and a task in the worker. Then it starts
// the dependencies with "make init-db", applies the migrations, runs the
// server (and the worker) the way "make run" does and calls the API:
//
//   - with real authentication against a fake RFC 7662 endpoint: no token
//     is refused, a good token passes, a blocked method is refused;
//   - with the local settings of "make run": X-Mock-User-Id passes, the
//     event published by Ping reaches the worker and the task runs.
//
// The cases run one at a time because the local dependencies use fixed
// ports. Set ZEN_TEST_E2E=1 to run it; it needs Docker and the network.
func TestGeneratedServiceRuns(t *testing.T) {
	if os.Getenv("ZEN_TEST_E2E") == "" {
		t.Skip("set ZEN_TEST_E2E=1 to run (needs Docker and the network)")
	}
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go not in PATH")
	}
	if err := exec.CommandContext(t.Context(), "docker", "info").Run(); err != nil {
		t.Skip("docker is not available")
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	local := localKitchenModules(t, root)
	only := os.Getenv("ZEN_TEST_E2E_CASE")
	for _, name := range slices.Sorted(maps.Keys(serviceGoldenCases)) {
		if only != "" && name != only {
			continue
		}
		t.Run(name, func(t *testing.T) {
			p := serviceGoldenCases[name]
			p.applyDefaults()
			runE2E(t, goBin, p, local)
		})
	}
}

// e2eQueue is the SQS queue of the e2e event, created by "make init-db".
const e2eQueue = "http://localhost:9324/000000000000/e2e"

func runE2E(t *testing.T, goBin string, p serviceParams, local map[string]string) {
	dir, goCmd := prepareService(t, goBin, p, local, func(dir string) { e2eEdit(t, p, dir) })
	makeCmd := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "make", append([]string{"-s"}, args...)...) //nolint:gosec // fixed targets
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	t.Cleanup(func() {
		cmd := exec.CommandContext(context.WithoutCancel(t.Context()), "make", "-s", "down")
		cmd.Dir = dir
		_ = cmd.Run()
	})
	makeCmd("init-db", "LOCAL_SUBSCRIPTIONS=e2e:e2e-worker", "LOCAL_TOPICS=e2e", "LOCAL_QUEUES=e2e")
	if p.SQL() {
		makeCmd("migrate-up")
	}
	goCmd("build", "-o", "bin/", "./cmd/...")
	server := filepath.Join(dir, "bin", "server")
	localEnv := makeRunEnv(t, makeCmd)

	t.Run("auth", func(t *testing.T) {
		idp := fakeIntrospection(p.Name)
		t.Cleanup(idp.Close)
		blocked := "/" + p.Snake() + ".v1.Internal" + p.Pascal() + "Service/InternalPing"
		env := append(slices.Clone(localEnv),
			"AUTH__DISABLED=false", "AUTH__MOCK_USERS=false",
			"AUTH__INTROSPECTION_URL="+idp.URL, "AUTH__CLIENT_ID="+p.Name, "AUTH__CLIENT_SECRET=secret",
			"AUTH__AUDIENCE="+p.Name, "AUTH__CACHE_KEY="+strings.Repeat("k", 32),
			"BLOCKED_METHODS="+blocked)
		base := startServer(t, server, env)
		expectStatus(t, base+"/ping", nil, http.StatusUnauthorized, "")
		bearer := map[string]string{"Authorization": "Bearer good"}
		expectStatus(t, base+"/ping", map[string]string{"Authorization": "Bearer bad"}, http.StatusUnauthorized, "")
		expectStatus(t, base+"/ping", bearer, http.StatusOK, "")
		expectStatus(t, base+"/internal/ping", bearer, http.StatusForbidden, "METHOD_DISABLED")
	})

	t.Run("local", func(t *testing.T) {
		var worker *proc
		if p.Worker() {
			admin := freePort(t)
			worker = startProc(t, filepath.Join(dir, "bin", "worker"), nil, append(slices.Clone(localEnv), "ADMIN__PORT="+admin))
			waitFor(t, worker, "worker /readyz", func() bool { return get("http://127.0.0.1:"+admin+"/readyz", nil) == http.StatusOK })
		}
		base := startServer(t, server, localEnv)
		expectStatus(t, base+"/ping", map[string]string{"X-Mock-User-Id": "u1"}, http.StatusOK, "")
		expectStatus(t, base+"/internal/ping", nil, http.StatusOK, "")
		if p.PubSub() {
			waitFor(t, worker, "the worker to consume the e2e event", func() bool {
				return strings.Contains(worker.output(), "e2e event consumed")
			})
		}
		if p.Jobs() {
			waitFor(t, worker, "the worker to run the e2e task", func() bool {
				return strings.Contains(worker.output(), "e2e task ran")
			})
		}
	})
}

// e2eEdit adds a Ping method to both services (Ping publishes an event when
// the service has a broker), a subscriber of that event to the worker, and
// a task that runs every second.
func e2eEdit(t *testing.T, p serviceParams, dir string) {
	t.Helper()
	write := func(rel, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(rel)), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(rel string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(rel))) //nolint:gosec // a file of the generated project
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	replace := func(rel, old, repl string) {
		t.Helper()
		s := read(rel)
		if !strings.Contains(s, old) {
			t.Fatalf("e2e edit: %s has no %q", rel, old)
		}
		write(rel, strings.Replace(s, old, repl, 1))
	}
	svc := p.Pascal() + "Service"
	proto := func(service, prefix, route string) string {
		return "syntax = \"proto3\";\n\npackage " + p.Snake() + ".v1;\n\nimport \"google/api/annotations.proto\";\n\n" +
			"message " + prefix + "PingRequest {}\nmessage " + prefix + "PingResponse {}\n\n" +
			"service " + service + " {\n  rpc " + prefix + "Ping(" + prefix + "PingRequest) returns (" + prefix + "PingResponse) {\n" +
			"    option (google.api.http) = {get: \"" + route + "\"};\n  }\n}\n"
	}
	write("proto/"+p.Snake()+"_service.proto", proto(svc, "", "/ping"))
	write("proto/"+p.Snake()+"_internal_service.proto", proto("Internal"+svc, "Internal", "/internal/ping"))

	topic := map[string]string{brokerGCP: "e2e", brokerKafka: "e2e", brokerSQS: e2eQueue}[p.Broker]
	publish := ""
	if p.PubSub() {
		publish = `
	msg, err := pubsub.NewJSON(map[string]string{"text": "e2e"})
	if err != nil {
		return nil, err
	}
	if _, err := s.deps.Broker.Publish(ctx, "` + topic + `", msg); err != nil {
		return nil, err
	}`
	}
	imports := ""
	if p.PubSub() {
		imports = "\t\"github.com/dungnh3/kitchen/pubsub\"\n"
	}
	write("internal/services/ping.go", `package services

import (
	"context"

`+imports+`	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"

	"`+p.Module+`/pb"
)

func (s *Service) RegisterGateway(ctx context.Context, mux *runtime.ServeMux, conn *grpc.ClientConn) error {
	if err := pb.Register`+svc+`Handler(ctx, mux, conn); err != nil {
		return err
	}
	return pb.RegisterInternal`+svc+`Handler(ctx, mux, conn)
}

func (s *Service) Ping(ctx context.Context, _ *pb.PingRequest) (*pb.PingResponse, error) {`+publish+`
	return &pb.PingResponse{}, nil
}

func (s *Service) InternalPing(context.Context, *pb.InternalPingRequest) (*pb.InternalPingResponse, error) {
	return &pb.InternalPingResponse{}, nil
}
`)

	if p.PubSub() {
		args := map[string]string{brokerGCP: `"e2e-worker"`, brokerKafka: `"e2e", "e2e-worker"`, brokerSQS: `"` + e2eQueue + `"`}[p.Broker]
		replace("cmd/worker/main.go", "\t\"github.com/dungnh3/kitchen/server\"\n",
			"\t\"github.com/dungnh3/kitchen/pubsub\"\n\t\"github.com/dungnh3/kitchen/server\"\n")
		replace("cmd/worker/main.go", "\n\tif len(runners) == 0 {", `
	consume, err := deps.Subscribe(`+args+`, pubsub.JSON(func(ctx context.Context, _ map[string]string, _ *pubsub.Message) error {
		deps.Logger.InfoContext(ctx, "e2e event consumed")
		return nil
	}))
	if err != nil {
		return err
	}
	runners = append(runners, consume)

	if len(runners) == 0 {`)
	}
	if p.Jobs() {
		write("internal/scheduler/scheduler.go", `package scheduler

import (
	"context"
	"time"

	"github.com/dungnh3/kitchen/jobs"
	"github.com/dungnh3/kitchen/log"
)

type e2eTask struct{}

func (e2eTask) Kind() string { return "e2e" }

type e2eWorker struct{ logger *log.Logger }

func (w e2eWorker) Work(ctx context.Context, _ *jobs.Job[e2eTask]) error {
	w.logger.InfoContext(ctx, "e2e task ran")
	return nil
}

func RegisterTasks(reg *jobs.Registry, logger *log.Logger) error {
	return jobs.Register(reg, e2eWorker{logger: logger})
}

func PeriodicTasks() []jobs.Periodic {
	return []jobs.Periodic{jobs.Every(time.Second, func() jobs.Args { return e2eTask{} })}
}
`)
	}
}

// makeRunEnv returns the environment of "make run": the process
// environment plus the assignments that the recipe puts before "go run".
func makeRunEnv(t *testing.T, makeCmd func(...string) string) []string {
	t.Helper()
	line := makeCmd("-n", "run")
	env := append(os.Environ(), "GOWORK=off")
	for f := range strings.FieldsSeq(line) {
		if f == "go" {
			return env
		}
		if !strings.Contains(f, "=") {
			t.Fatalf("make -n run: unexpected %q in %q", f, line)
		}
		env = append(env, f)
	}
	t.Fatalf("make -n run: no go command in %q", line)
	return nil
}

// fakeIntrospection answers RFC 7662 requests: the token "good" is active
// for aud.
func fakeIntrospection(aud string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]any{"active": false}
		if r.PostFormValue("token") == "good" {
			resp = map[string]any{"active": true, "sub": "u1", "aud": aud, "exp": time.Now().Add(time.Hour).Unix()}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
}

// startServer runs the server on free ports and waits until it is
// ready; it returns the REST base URL.
func startServer(t *testing.T, bin string, env []string) string {
	t.Helper()
	httpPort, grpcPort := freePort(t), freePort(t)
	sp := startProc(t, bin, nil, append(slices.Clone(env), "SERVER__HTTP__PORT="+httpPort, "SERVER__GRPC__PORT="+grpcPort))
	base := "http://127.0.0.1:" + httpPort
	waitFor(t, sp, "server /readyz", func() bool { return get(base+"/readyz", nil) == http.StatusOK })
	return base
}

func expectStatus(t *testing.T, url string, headers map[string]string, want int, wantBody string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want || !strings.Contains(string(body), wantBody) {
		t.Errorf("GET %s %v: %d %s, want %d containing %q", url, headers, resp.StatusCode, body, want, wantBody)
	}
}

// get returns the status of a GET, or 0 when the request fails.
func get(url string, headers map[string]string) int {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		return 0
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// proc is a running command whose output is kept for the test.
type proc struct {
	cmd  *exec.Cmd
	mu   sync.Mutex
	out  bytes.Buffer
	done chan struct{}
}

func (p *proc) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.out.Write(b)
}

func (p *proc) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.out.String()
}

func (p *proc) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// startProc starts bin; the test stops it with SIGINT and expects a clean
// exit.
func startProc(t *testing.T, bin string, args, env []string) *proc {
	t.Helper()
	p := &proc{done: make(chan struct{})}
	p.cmd = exec.Command(bin, args...) //nolint:gosec,noctx // the binary built by the test; stopped with SIGINT below
	p.cmd.Env = env
	p.cmd.Stdout, p.cmd.Stderr = p, p
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var waitErr error
	go func() { waitErr = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		_ = p.cmd.Process.Signal(syscall.SIGINT)
		select {
		case <-p.done:
			if waitErr != nil {
				t.Errorf("%s %v: %v\n%s", filepath.Base(bin), args, waitErr, p.output())
			}
		case <-time.After(45 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
			t.Errorf("%s %v did not stop on SIGINT\n%s", filepath.Base(bin), args, p.output())
		}
	})
	return p
}

// waitFor polls cond every 200ms for up to 60s; it fails at once if p
// exits.
func waitFor(t *testing.T, p *proc, what string, cond func() bool) {
	t.Helper()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(60 * time.Second)
	for !cond() {
		if p != nil && p.exited() {
			t.Fatalf("waiting for %s: the process exited\n%s", what, p.output())
		}
		select {
		case <-tick.C:
		case <-deadline:
			out := ""
			if p != nil {
				out = p.output()
			}
			t.Fatalf("timed out waiting for %s\n%s", what, out)
		}
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}
