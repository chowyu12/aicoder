package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chowyu12/aicoder/internal/eventbus"
	"github.com/chowyu12/aicoder/internal/task"
)

// --- stub pipeline ---------------------------------------------------------

// stubPipe lets a test inject fixed returns and counts invocations. It's
// deliberately simpler than a mock library — we only need to know what
// was called and reply with canned values.
type stubPipe struct {
	testResult TestResult
	testErr    error
	mrResult   MRResult
	mrErr      error

	selfTestCalls atomic.Int32
	createMRCalls atomic.Int32
}

func (s *stubPipe) SelfTest(_ context.Context, _ *task.Task) (TestResult, error) {
	s.selfTestCalls.Add(1)
	return s.testResult, s.testErr
}

func (s *stubPipe) CreateMR(_ context.Context, _ *task.Task) (MRResult, error) {
	s.createMRCalls.Add(1)
	return s.mrResult, s.mrErr
}

// --- end-to-end Runner tests ----------------------------------------------

// driveToSelfTesting walks a freshly-submitted task up to self_testing
// using ONLY the Service API, so the Runner subscribes to a realistic
// stream of events.
func driveToSelfTesting(t *testing.T, svc *task.Service) *task.Task {
	t.Helper()
	tk, err := svc.Submit(t.Context(), task.SubmitInput{
		Repo: "r", BaseRef: "main", Prompt: "p", Actor: "u",
	})
	if err != nil {
		t.Fatal(err)
	}
	planJSON := []byte(`{"summary":"s","task_kind":"other",
		"analysis":{"requirement":"r","scope_in":["a"],"scope_out":[],"impact":[]},
		"files_to_change":[],"proto_changes":[],"ddl_changes":[],
		"test_strategy":{"unit":["T"],"cmd":"c"},"risks":[],
		"rollback":"r","acceptance":["a"],"questions_for_reviewer":[],
		"estimated_tokens":{"plan":1,"apply":1}}`)
	if _, err := svc.WorkerPick(t.Context(), tk.ID, "w"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PlanOK(t.Context(), tk.ID, "w", planJSON, "sess"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Approve(t.Context(), tk.ID, "u", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.WorkerPick(t.Context(), tk.ID, "w"); err != nil {
		t.Fatal(err)
	}
	out, err := svc.ApplyOK(t.Context(), tk.ID, "w", []byte(`{"status":"ok","changed_files":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRunner_SelfTestPass_CallsTestPass(t *testing.T) {
	store := task.NewMemStore()
	bus := eventbus.New()
	defer bus.Close()
	svc := task.NewService(store, task.WithPublisher(eventbus.PublisherFunc(bus)))

	pipe := &stubPipe{testResult: TestResult{Pass: true}}
	r := New(svc, bus, pipe, WithLogger(slog.Default()))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	tk := driveToSelfTesting(t, svc)
	waitFor(t, "task to advance past self_testing", func() bool {
		got, _ := svc.Get(t.Context(), tk.ID)
		return got != nil && got.State == task.StateMRCreating
	})
	if got := pipe.selfTestCalls.Load(); got != 1 {
		t.Fatalf("SelfTest calls = %d want 1", got)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
}

func TestRunner_SelfTestFail_CallsTestFailWithLog(t *testing.T) {
	store := task.NewMemStore()
	bus := eventbus.New()
	defer bus.Close()
	svc := task.NewService(store, task.WithPublisher(eventbus.PublisherFunc(bus)))

	pipe := &stubPipe{testResult: TestResult{Pass: false, Log: "TestFoo FAIL\n"}}
	r := New(svc, bus, pipe)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = r.Run(ctx) }()

	tk := driveToSelfTesting(t, svc)
	waitFor(t, "task to loop back to applying", func() bool {
		got, _ := svc.Get(t.Context(), tk.ID)
		return got != nil && got.State == task.StateApplying
	})
	events, _ := svc.ListEvents(t.Context(), tk.ID)
	found := false
	for _, ev := range events {
		if ev.Event == task.EvtTestFail {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("EvtTestFail not recorded in %+v", events)
	}
}

func TestRunner_SelfTestErr_TreatedAsFail(t *testing.T) {
	store := task.NewMemStore()
	bus := eventbus.New()
	defer bus.Close()
	svc := task.NewService(store, task.WithPublisher(eventbus.PublisherFunc(bus)))

	pipe := &stubPipe{testErr: errors.New("runner exploded")}
	r := New(svc, bus, pipe)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = r.Run(ctx) }()

	tk := driveToSelfTesting(t, svc)
	waitFor(t, "task to loop back to applying", func() bool {
		got, _ := svc.Get(t.Context(), tk.ID)
		return got != nil && got.State == task.StateApplying
	})
}

func TestRunner_MRCreate_CallsMROK(t *testing.T) {
	store := task.NewMemStore()
	bus := eventbus.New()
	defer bus.Close()
	svc := task.NewService(store, task.WithPublisher(eventbus.PublisherFunc(bus)))

	pipe := &stubPipe{
		testResult: TestResult{Pass: true},
		mrResult:   MRResult{URL: "https://gl/x/-/merge_requests/99"},
	}
	r := New(svc, bus, pipe)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = r.Run(ctx) }()

	tk := driveToSelfTesting(t, svc)
	waitFor(t, "task to reach done", func() bool {
		got, _ := svc.Get(t.Context(), tk.ID)
		return got != nil && got.State == task.StateDone
	})
	if got := pipe.createMRCalls.Load(); got != 1 {
		t.Fatalf("CreateMR calls = %d want 1", got)
	}
}

func TestRunner_MRError_LeavesTaskStuckInMRCreating(t *testing.T) {
	store := task.NewMemStore()
	bus := eventbus.New()
	defer bus.Close()
	svc := task.NewService(store, task.WithPublisher(eventbus.PublisherFunc(bus)))

	pipe := &stubPipe{
		testResult: TestResult{Pass: true},
		mrErr:      errors.New("glab down"),
	}
	r := New(svc, bus, pipe)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = r.Run(ctx) }()

	tk := driveToSelfTesting(t, svc)
	waitFor(t, "task to reach mr_creating", func() bool {
		got, _ := svc.Get(t.Context(), tk.ID)
		return got != nil && got.State == task.StateMRCreating
	})

	// Pipeline returned an error → task should stay in mr_creating,
	// not be forced to done. Wait briefly to ensure nothing else moves it.
	time.Sleep(100 * time.Millisecond)
	got, _ := svc.Get(t.Context(), tk.ID)
	if got.State != task.StateMRCreating {
		t.Fatalf("unexpected state after mr err: %s", got.State)
	}
}

// --- Demo -----------------------------------------------------------------

func TestDemoPipeline_SelfTestAlwaysPasses(t *testing.T) {
	p := &DemoPipeline{}
	res, err := p.SelfTest(t.Context(), &task.Task{ID: "t"})
	if err != nil || !res.Pass {
		t.Fatalf("want pass, got %+v err=%v", res, err)
	}
}

func TestDemoPipeline_CreateMRUsesTemplate(t *testing.T) {
	p := &DemoPipeline{MRURLTemplate: "https://demo/%s"}
	res, err := p.CreateMR(t.Context(), &task.Task{ID: "t-xyz"})
	if err != nil || res.URL != "https://demo/t-xyz" {
		t.Fatalf("url = %q err=%v", res.URL, err)
	}
}

func TestDemoPipeline_DelayRespectsContext(t *testing.T) {
	p := &DemoPipeline{TestDelay: 2 * time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := p.SelfTest(ctx, &task.Task{ID: "t"})
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("returned too late (elapsed=%s) — ctx not honoured", elapsed)
	}
}

// --- helpers --------------------------------------------------------------

// waitFor polls cond every 10ms, failing with what after 2s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}
