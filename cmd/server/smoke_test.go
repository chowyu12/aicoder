package main

// Smoke test for the server binary assembly: it stands up Service + Bus +
// Worker + Janitor + UI behind a real http.Server on a random port, then
// exercises the "submit → plan → approve → apply → test_pass → mr_ok →
// done" happy path end-to-end. If any wiring regresses (e.g. the demo
// finalizer stops subscribing, or httpapi forgets to mount a route) this
// test fails well before anyone tries the binary in person.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/chowyu12/aicoder/internal/demoexec"
	"github.com/chowyu12/aicoder/internal/eventbus"
	"github.com/chowyu12/aicoder/internal/httpapi"
	"github.com/chowyu12/aicoder/internal/janitor"
	"github.com/chowyu12/aicoder/internal/pipeline"
	"github.com/chowyu12/aicoder/internal/task"
	ui "github.com/chowyu12/aicoder/web/ui"
)

// setupServer mirrors run() but skips the signal handling and flag parsing
// so the test can drive assembly/teardown directly. It returns a base URL
// and a teardown function.
func setupServer(t *testing.T) (string, func()) {
	t.Helper()

	ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGINT, syscall.SIGTERM)

	// Using MemStore here — the smoke test shouldn't touch disk. The
	// SQLite path is covered in internal/task/store_sql_test.go.
	store := task.NewMemStore()
	bus := eventbus.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	svc := task.NewService(store, task.WithPublisher(eventbus.PublisherFunc(bus)))

	planExec := demoexec.NewPlanExecutor(demoexec.Config{
		PlanDelayMin: time.Millisecond, PlanDelayMax: 2 * time.Millisecond,
	})
	applyExec := demoexec.NewApplyExecutor(demoexec.Config{
		ApplyDelayMin: time.Millisecond, ApplyDelayMax: 2 * time.Millisecond,
	})
	w := task.NewWorker("smoke-1", svc, store, planExec, applyExec,
		task.WithPollInterval(20*time.Millisecond),
		task.WithHeartbeatInterval(200*time.Millisecond),
		task.WithLogger(logger),
	)

	sweeper := janitor.NewSweeper(svc, store,
		janitor.WithInterval(100*time.Millisecond),
		janitor.WithTimeout(10*time.Second),
		janitor.WithLogger(logger),
	)

	// Fast DemoPipeline: zero delays so the smoke test finishes quickly.
	pipeRunner := pipeline.New(svc, bus, &pipeline.DemoPipeline{},
		pipeline.WithLogger(logger),
	)

	api := httpapi.New(svc, bus,
		httpapi.WithLogger(logger),
		httpapi.WithUI(ui.FS()),
	)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 2 * time.Second}

	var wg sync.WaitGroup
	wg.Go(func() { _ = w.Run(ctx) })
	wg.Go(func() { _ = sweeper.Run(ctx) })
	wg.Go(func() { _ = pipeRunner.Run(ctx) })
	wg.Go(func() { _ = srv.Serve(ln) })

	baseURL := "http://" + ln.Addr().String()

	teardown := func() {
		stop()
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		bus.Close()
		wg.Wait()
	}
	return baseURL, teardown
}

func TestSmoke_HealthzAndRoot(t *testing.T) {
	base, teardown := setupServer(t)
	defer teardown()

	// /healthz
	resp, err := http.Get(base + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("healthz status = %d", resp.StatusCode)
	}

	// / → should return the embedded index.html.
	r2, err := http.Get(base + "/")
	if err != nil {
		t.Fatalf("get /: %v", err)
	}
	defer r2.Body.Close()
	body, _ := io.ReadAll(r2.Body)
	if r2.StatusCode != 200 {
		t.Fatalf("/ status = %d body = %s", r2.StatusCode, body)
	}
	if !bytes.Contains(body, []byte("AI Coder")) {
		t.Fatalf("embedded UI missing: %q", body[:min(200, len(body))])
	}
}

// TestSmoke_HappyPath drives a task through the full state machine via the
// HTTP API. It's timing-sensitive (demoexec sleeps + demoFinalizer sleeps),
// but waiting 10s for completion in this synthetic setup is plenty.
func TestSmoke_HappyPath(t *testing.T) {
	base, teardown := setupServer(t)
	defer teardown()

	// 1) Submit.
	submit := map[string]string{
		"repo":     "devops-service",
		"base_ref": "master",
		"kind":     "base_crud",
		"title":    "smoke",
		"prompt":   "please add a demo CRUD",
		"actor":    "tester",
	}
	task1 := postJSON[map[string]any](t, base+"/api/tasks", submit, 201)
	taskID, _ := task1["id"].(string)
	if taskID == "" {
		t.Fatal("no task id returned")
	}

	// 2) Wait for plan_ready.
	waitForState(t, base, taskID, "plan_ready", 5*time.Second)

	// 3) Approve → worker picks up apply → finalizer drives self_testing →
	//    mr_creating → done.
	approve := map[string]string{"actor": "tester", "comments": "lgtm"}
	postJSON[map[string]any](t, base+"/api/tasks/"+taskID+"/approve", approve, 200)

	waitForState(t, base, taskID, "done", 10*time.Second)

	// 4) Event log should include all major transitions.
	events := getJSON[map[string]any](t, base+"/api/tasks/"+taskID+"/events", 200)
	seen := map[string]bool{}
	for _, raw := range events["events"].([]any) {
		e := raw.(map[string]any)
		seen[e["to"].(string)] = true
	}
	for _, need := range []string{"queued", "planning", "plan_ready", "applying", "self_testing", "mr_creating", "done"} {
		if !seen[need] {
			t.Fatalf("missing state %q in event log; saw %+v", need, keys(seen))
		}
	}
}

// TestSmoke_SSEReplay opens the bus-wide SSE endpoint and makes sure we get
// at least one event after submitting a task.
func TestSmoke_SSEStream(t *testing.T) {
	base, teardown := setupServer(t)
	defer teardown()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/events/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("stream status = %d", resp.StatusCode)
	}

	// Fire a submit after the stream is open.
	go func() {
		postJSON[map[string]any](t, base+"/api/tasks", map[string]string{
			"repo": "a", "base_ref": "master", "kind": "base_crud",
			"title": "sse", "prompt": "x", "actor": "t",
		}, 201)
	}()

	// Read until we see at least one data line with to/plan_ready or
	// to/queued (whichever arrives first is fine).
	r := bufio.NewReader(resp.Body)
	seen := 0
	for seen < 1 {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("read: %v; saw %d frames", err, seen)
		}
		if strings.HasPrefix(line, "data:") {
			seen++
		}
	}
}

// ---------- helpers ---------------------------------------------------------

func postJSON[T any](t *testing.T, url string, body any, wantStatus int) T {
	t.Helper()
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(body); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(url, "application/json", &buf)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != wantStatus {
		t.Fatalf("POST %s: status %d want %d, body=%s", url, resp.StatusCode, wantStatus, raw)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode: %v body=%s", err, raw)
	}
	return out
}

func getJSON[T any](t *testing.T, url string, wantStatus int) T {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != wantStatus {
		t.Fatalf("GET %s: status %d want %d, body=%s", url, resp.StatusCode, wantStatus, raw)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode: %v body=%s", err, raw)
	}
	return out
}

func waitForState(t *testing.T, base, id, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		tk := getJSON[map[string]any](t, base+"/api/tasks/"+id, 200)
		if tk["state"] == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	tk := getJSON[map[string]any](t, base+"/api/tasks/"+id, 200)
	t.Fatalf("timeout waiting for state=%q; current=%v", want, tk["state"])
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

