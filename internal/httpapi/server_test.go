package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chowyu12/aicoder/internal/eventbus"
	"github.com/chowyu12/aicoder/internal/task"
)

// harness wires Service + Bus + Server on top of a MemStore for realistic
// integration tests. Using httptest.Server means we go through the real
// HTTP stack (including headers, chunked writes, Flush), not just the
// handler function.
type harness struct {
	t      *testing.T
	svc    *task.Service
	bus    *eventbus.Bus
	server *httptest.Server
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	store := task.NewMemStore()
	bus := eventbus.New(
		eventbus.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	svc := task.NewService(store, task.WithPublisher(bus.Publish))
	srv := New(svc, bus)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	t.Cleanup(bus.Close)
	return &harness{t: t, svc: svc, bus: bus, server: ts}
}

func (h *harness) do(method, path string, body any) *http.Response {
	h.t.Helper()
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			h.t.Fatal(err)
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, h.server.URL+path, rdr)
	if err != nil {
		h.t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	return resp
}

func decodeBody(t *testing.T, resp *http.Response, dst any) {
	t.Helper()
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		t.Fatalf("decode body: %v", err)
	}
}

// ----- REST happy path -----

func TestAPI_SubmitGetAndList(t *testing.T) {
	h := newHarness(t)

	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
		"repo":     "devops-service",
		"base_ref": "master",
		"kind":     "base_crud",
		"title":    "add contract_archive",
		"prompt":   "please add a CRUD for contract_archive",
		"actor":    "user:alice",
		"metadata": map[string]string{"ones_id": "CE-42"},
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("submit status=%d", resp.StatusCode)
	}
	var created taskDTO
	decodeBody(t, resp, &created)
	if created.ID == "" || created.State != "queued" {
		t.Fatalf("bad created DTO: %+v", created)
	}
	if created.Metadata["ones_id"] != "CE-42" {
		t.Fatalf("metadata round-trip failed: %+v", created.Metadata)
	}

	// GET single
	resp = h.do(http.MethodGet, "/api/tasks/"+created.ID, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get status=%d", resp.StatusCode)
	}
	var got taskDTO
	decodeBody(t, resp, &got)
	if got.ID != created.ID {
		t.Fatalf("id mismatch")
	}

	// LIST by state
	resp = h.do(http.MethodGet, "/api/tasks?state=queued", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status=%d", resp.StatusCode)
	}
	var listResp struct {
		Tasks []taskDTO `json:"tasks"`
	}
	decodeBody(t, resp, &listResp)
	if len(listResp.Tasks) != 1 {
		t.Fatalf("list size = %d", len(listResp.Tasks))
	}
}

func TestAPI_GetNotFound(t *testing.T) {
	h := newHarness(t)
	resp := h.do(http.MethodGet, "/api/tasks/no-such-id", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status=%d, want 404", resp.StatusCode)
	}
	var err errorBody
	_ = json.NewDecoder(resp.Body).Decode(&err)
	if err.Code != "not_found" {
		t.Fatalf("code = %q", err.Code)
	}
}

func TestAPI_IllegalTransitionIsConflict(t *testing.T) {
	h := newHarness(t)
	// A brand-new queued task can't be approved.
	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
		"repo": "r", "base_ref": "main", "prompt": "p", "actor": "u",
	})
	var tk taskDTO
	decodeBody(t, resp, &tk)

	resp = h.do(http.MethodPost, "/api/tasks/"+tk.ID+"/approve", map[string]any{
		"actor": "user:lead", "comments": "too early",
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status=%d, want 409", resp.StatusCode)
	}
}

func TestAPI_SubmitValidationRejected(t *testing.T) {
	h := newHarness(t)
	// missing actor/prompt
	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{"repo": "r"})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError && resp.StatusCode != http.StatusBadRequest {
		// Service returns a bare error string, we currently map unknown
		// Service errors to 500. Acceptable either way as long as the
		// request is not silently accepted.
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
}

func TestAPI_DecodeStrict_UnknownFieldsReject(t *testing.T) {
	h := newHarness(t)
	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
		"repo": "r", "base_ref": "main", "prompt": "p", "actor": "u",
		"not_a_real_field": "oops",
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d, want 400", resp.StatusCode)
	}
}

func TestAPI_ReviewActions_HappyChain(t *testing.T) {
	h := newHarness(t)
	// submit → worker picks → plan_ok (through service directly to avoid
	// needing a fake worker) → approve via HTTP
	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
		"repo": "r", "base_ref": "main", "prompt": "p", "actor": "u",
	})
	var tk taskDTO
	decodeBody(t, resp, &tk)
	if _, err := h.svc.WorkerPick(t.Context(), tk.ID, "worker:test"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.PlanOK(t.Context(), tk.ID, "worker:test", []byte(`{}`), "sess"); err != nil {
		t.Fatal(err)
	}

	resp = h.do(http.MethodPost, "/api/tasks/"+tk.ID+"/approve", map[string]any{
		"actor": "user:lead", "comments": "LGTM",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("approve status=%d", resp.StatusCode)
	}
	var got taskDTO
	decodeBody(t, resp, &got)
	if got.State != "approved" {
		t.Fatalf("state after approve: %s", got.State)
	}

	// events should have enqueue + worker_pick + plan_ok + approve (4)
	resp = h.do(http.MethodGet, "/api/tasks/"+tk.ID+"/events", nil)
	var ev struct {
		Events []eventDTO `json:"events"`
	}
	decodeBody(t, resp, &ev)
	if len(ev.Events) != 4 {
		t.Fatalf("events len=%d, want 4", len(ev.Events))
	}
	if ev.Events[3].Event != "approve" {
		t.Fatalf("last event = %s", ev.Events[3].Event)
	}
}

func TestAPI_ReviewActorRequired(t *testing.T) {
	h := newHarness(t)
	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
		"repo": "r", "base_ref": "main", "prompt": "p", "actor": "u",
	})
	var tk taskDTO
	decodeBody(t, resp, &tk)

	resp = h.do(http.MethodPost, "/api/tasks/"+tk.ID+"/cancel", map[string]any{
		"reason": "no actor",
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d, want 400 for missing actor", resp.StatusCode)
	}
}

func TestAPI_Healthz(t *testing.T) {
	h := newHarness(t)
	resp := h.do(http.MethodGet, "/healthz", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}

// ----- SSE -----

// sseFrame is one parsed SSE event.
type sseFrame struct {
	EventID string
	Event   string
	Data    string
}

// readSSE collects frames from an open SSE response until `want` frames
// are received or ctx is done. Comments (": ...") are discarded.
func readSSE(ctx context.Context, body io.Reader, want int) ([]sseFrame, error) {
	br := bufio.NewReader(body)
	var frames []sseFrame
	var cur sseFrame

	// We read line by line; a blank line dispatches the current frame.
	readOne := func() (string, error) {
		// block forever; caller signals done via ctx.
		line, err := br.ReadString('\n')
		return strings.TrimRight(line, "\r\n"), err
	}

	type result struct {
		frames []sseFrame
		err    error
	}
	out := make(chan result, 1)
	go func() {
		for {
			line, err := readOne()
			if err != nil {
				out <- result{frames, err}
				return
			}
			if line == "" {
				if cur.Data != "" || cur.Event != "" || cur.EventID != "" {
					frames = append(frames, cur)
					cur = sseFrame{}
					if len(frames) >= want {
						out <- result{frames, nil}
						return
					}
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			switch {
			case strings.HasPrefix(line, "id: "):
				cur.EventID = line[4:]
			case strings.HasPrefix(line, "event: "):
				cur.Event = line[7:]
			case strings.HasPrefix(line, "data: "):
				cur.Data = line[6:]
			}
		}
	}()

	select {
	case <-ctx.Done():
		return frames, ctx.Err()
	case r := <-out:
		return r.frames, r.err
	}
}

func TestAPI_SSE_BusStreamReceivesLiveEvents(t *testing.T) {
	h := newHarness(t)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.server.URL+"/api/events/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	// Give the server a moment to install its subscription; then submit
	// in a goroutine so the stream fills while we're reading.
	var submitted taskDTO
	go func() {
		// Tiny delay so the subscribe runs first; both orders are safe
		// for correctness (subscribe-before-publish is the important
		// window), this just makes the test deterministic.
		time.Sleep(20 * time.Millisecond)
		resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
			"repo": "r", "base_ref": "main", "prompt": "p", "actor": "user:alice",
		})
		decodeBody(t, resp, &submitted)
	}()

	frames, err := readSSE(ctx, resp.Body, 1)
	if err != nil && err != context.DeadlineExceeded {
		t.Fatalf("readSSE: %v", err)
	}
	if len(frames) < 1 {
		t.Fatalf("expected at least 1 SSE frame, got %d", len(frames))
	}
	if frames[0].Event != "task_event" {
		t.Fatalf("event name = %q", frames[0].Event)
	}

	var payload eventDTO
	if err := json.Unmarshal([]byte(frames[0].Data), &payload); err != nil {
		t.Fatalf("decode data: %v", err)
	}
	if payload.Event != "enqueue" {
		t.Fatalf("first event = %s, want enqueue", payload.Event)
	}
}

func TestAPI_SSE_TaskStreamFiltersByTaskID(t *testing.T) {
	h := newHarness(t)

	// Pre-seed one task so we have an id to subscribe to.
	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
		"repo": "r", "base_ref": "main", "prompt": "p", "actor": "user:alice",
	})
	var tk taskDTO
	decodeBody(t, resp, &tk)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s/api/tasks/%s/stream", h.server.URL, tk.ID)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	// Drive two events on `tk` plus one decoy on another task.
	go func() {
		time.Sleep(20 * time.Millisecond)
		_, _ = h.svc.WorkerPick(t.Context(), tk.ID, "worker:x")
		// Decoy: submit another task; its events should NOT reach this stream.
		resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
			"repo": "r", "base_ref": "main", "prompt": "p", "actor": "u",
		})
		resp.Body.Close()
		_, _ = h.svc.PlanErr(t.Context(), tk.ID, "worker:x", nil)
	}()

	frames, _ := readSSE(ctx, resp.Body, 2)
	if len(frames) < 2 {
		t.Fatalf("expected 2 filtered frames, got %d", len(frames))
	}
	for _, f := range frames {
		var p eventDTO
		if err := json.Unmarshal([]byte(f.Data), &p); err != nil {
			t.Fatal(err)
		}
		if p.TaskID != tk.ID {
			t.Fatalf("filter leaked: taskID=%s, want %s", p.TaskID, tk.ID)
		}
	}
}

func TestAPI_SSE_ReplayReturnsHistoricEvents(t *testing.T) {
	h := newHarness(t)

	// Submit + progress through two events BEFORE subscribing.
	resp := h.do(http.MethodPost, "/api/tasks", map[string]any{
		"repo": "r", "base_ref": "main", "prompt": "p", "actor": "user:alice",
	})
	var tk taskDTO
	decodeBody(t, resp, &tk)
	if _, err := h.svc.WorkerPick(t.Context(), tk.ID, "worker:x"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s/api/tasks/%s/stream?replay=1", h.server.URL, tk.ID)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	frames, _ := readSSE(ctx, resp.Body, 2)
	if len(frames) < 2 {
		t.Fatalf("expected 2 replayed frames, got %d", len(frames))
	}

	// First event should be the enqueue (oldest); second, worker_pick.
	var e0, e1 eventDTO
	_ = json.Unmarshal([]byte(frames[0].Data), &e0)
	_ = json.Unmarshal([]byte(frames[1].Data), &e1)
	if e0.Event != "enqueue" || e1.Event != "worker_pick" {
		t.Fatalf("replay order wrong: %s then %s", e0.Event, e1.Event)
	}
}

func TestAPI_SSE_NoBusReturns501(t *testing.T) {
	store := task.NewMemStore()
	svc := task.NewService(store)
	srv := New(svc, nil) // no bus
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/api/events/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("status=%d, want 501", resp.StatusCode)
	}
}
