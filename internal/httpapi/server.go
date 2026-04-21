// Package httpapi is a thin REST + SSE façade on top of task.Service and
// eventbus.Bus. It exists to let a browser / CLI / BFF drive the agent
// without learning the Go API. Everything here is deliberately
// translation: parse a request → call one Service method → marshal back.
// No business rules, no caching, no validation beyond payload shape —
// those belong to Service or the guards.
//
// Design choices:
//
//   - Standard library only. `http.ServeMux` method+path patterns (Go 1.22+)
//     are enough for our route shape; pulling in chi/gin would be overkill.
//   - Errors are mapped once, in `writeError`, so every handler has the
//     same HTTP status story and a stable JSON shape {code, message}.
//   - Write handlers never echo big Prompt blobs back; they return the
//     current *Task snapshot (unconditionally, not a diff).
//   - SSE lives next door in sse.go to keep streaming concerns isolated.
package httpapi

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"

	"github.com/chowyu12/aicoder/internal/eventbus"
	"github.com/chowyu12/aicoder/internal/task"
)

// Server carries the dependencies every handler needs. Construct one per
// process and call Handler() to get the root http.Handler.
type Server struct {
	svc    *task.Service
	bus    *eventbus.Bus
	log    *slog.Logger
	uiFS   fs.FS  // optional static UI served from "/"; nil → no UI
	uiRoot string // single-page entry path, default "index.html"
}

// Option configures a Server.
type Option func(*Server)

// WithLogger plugs in a structured logger. Default: slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(s *Server) {
		if l != nil {
			s.log = l
		}
	}
}

// WithUI mounts a static single-page UI at "/". Any GET that is not a
// known API/healthz/stream route is served from fsys. Files are looked
// up literally; missing paths fall back to "index.html" so client-side
// routers can own the URL.
//
// Pass a nil fsys to disable (default). For an embedded UI, pass
// fs.Sub(embedFS, "web/ui") so the FS root is the directory that holds
// index.html.
func WithUI(fsys fs.FS) Option {
	return func(s *Server) {
		s.uiFS = fsys
		if s.uiRoot == "" {
			s.uiRoot = "index.html"
		}
	}
}

// New wires a Server. bus may be nil if you don't plan to expose SSE; in
// that case the stream endpoints return 501 Not Implemented.
func New(svc *task.Service, bus *eventbus.Bus, opts ...Option) *Server {
	s := &Server{
		svc: svc,
		bus: bus,
		log: slog.Default(),
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Handler registers all routes and returns the composite http.Handler.
// The returned handler is safe for concurrent use.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	// Task collection / single-task lookups.
	mux.HandleFunc("POST /api/tasks", s.handleSubmit)
	mux.HandleFunc("GET  /api/tasks", s.handleList)
	mux.HandleFunc("GET  /api/tasks/{id}", s.handleGet)
	mux.HandleFunc("GET  /api/tasks/{id}/events", s.handleEvents)

	// Review / lifecycle actions.
	mux.HandleFunc("POST /api/tasks/{id}/approve", s.handleApprove)
	mux.HandleFunc("POST /api/tasks/{id}/reject", s.handleReject)
	mux.HandleFunc("POST /api/tasks/{id}/revise", s.handleRevise)
	mux.HandleFunc("POST /api/tasks/{id}/cancel", s.handleCancel)

	// Live streams.
	mux.HandleFunc("GET /api/tasks/{id}/stream", s.handleTaskStream)
	mux.HandleFunc("GET /api/events/stream", s.handleBusStream)

	// Optional single-page UI. Registered LAST so explicit API routes
	// take precedence via ServeMux pattern specificity.
	if s.uiFS != nil {
		mux.Handle("GET /", s.uiHandler())
	}

	return mux
}

// uiHandler serves static files from s.uiFS. Missing paths fall back to
// the SPA root so refreshing on a client-side route still works.
func (s *Server) uiHandler() http.Handler {
	fileServer := http.FileServerFS(s.uiFS)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/")
		if path == "" {
			path = s.uiRoot
		}
		if _, err := fs.Stat(s.uiFS, path); err != nil {
			// Not a real file — either rewrite to the SPA entry, or 404
			// for /api paths the mux already routed here because the user
			// attached UI without a matching API route. We prefer the SPA
			// fallback; /api is handled by the explicit routes above.
			r2 := r.Clone(r.Context())
			r2.URL.Path = "/" + s.uiRoot
			fileServer.ServeHTTP(w, r2)
			return
		}
		fileServer.ServeHTTP(w, r)
	})
}

// ---------- request models ---------------------------------------------------

type submitReq struct {
	Repo     string            `json:"repo"`
	BaseRef  string            `json:"base_ref"`
	Kind     string            `json:"kind"`
	Title    string            `json:"title"`
	Prompt   string            `json:"prompt"`
	Actor    string            `json:"actor"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type reviewReq struct {
	Actor    string `json:"actor"`
	Comments string `json:"comments,omitempty"`
	Feedback string `json:"feedback,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// ---------- task CRUD handlers ----------------------------------------------

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var in submitReq
	if err := decodeJSON(r, &in); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	tk, err := s.svc.Submit(r.Context(), task.SubmitInput{
		Repo:     in.Repo,
		BaseRef:  in.BaseRef,
		Kind:     in.Kind,
		Title:    in.Title,
		Prompt:   in.Prompt,
		Actor:    in.Actor,
		Metadata: in.Metadata,
	})
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, newTaskDTO(tk))
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	tk, err := s.svc.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, newTaskDTO(tk))
}

// handleList takes states as repeated query param: ?state=queued&state=planning.
// No state → empty collection (callers have to ask for something to avoid
// accidentally dumping the whole table).
func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	raw := r.URL.Query()["state"]
	states := make([]task.TaskState, 0, len(raw))
	for _, s := range raw {
		s = strings.TrimSpace(s)
		if s != "" {
			states = append(states, task.TaskState(s))
		}
	}
	if len(states) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{"tasks": []any{}})
		return
	}

	rows, err := s.svc.ListByState(r.Context(), states, 0)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	out := make([]taskDTO, 0, len(rows))
	for _, t := range rows {
		out = append(out, newTaskDTO(t))
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": out})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	events, err := s.svc.ListEvents(r.Context(), r.PathValue("id"))
	if err != nil {
		writeServiceError(w, err)
		return
	}
	out := make([]eventDTO, 0, len(events))
	for _, e := range events {
		out = append(out, newEventDTO(e))
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": out})
}

// ---------- review / lifecycle actions --------------------------------------

func (s *Server) handleApprove(w http.ResponseWriter, r *http.Request) {
	s.handleReview(w, r, func(ctx reviewCtx) (*task.Task, error) {
		return s.svc.Approve(r.Context(), ctx.id, ctx.actor, ctx.req.Comments)
	})
}

func (s *Server) handleReject(w http.ResponseWriter, r *http.Request) {
	s.handleReview(w, r, func(ctx reviewCtx) (*task.Task, error) {
		return s.svc.Reject(r.Context(), ctx.id, ctx.actor, ctx.req.Reason)
	})
}

func (s *Server) handleRevise(w http.ResponseWriter, r *http.Request) {
	s.handleReview(w, r, func(ctx reviewCtx) (*task.Task, error) {
		return s.svc.Revise(r.Context(), ctx.id, ctx.actor, ctx.req.Feedback)
	})
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	s.handleReview(w, r, func(ctx reviewCtx) (*task.Task, error) {
		return s.svc.Cancel(r.Context(), ctx.id, ctx.actor, ctx.req.Reason)
	})
}

type reviewCtx struct {
	id    string
	actor string
	req   reviewReq
}

// handleReview centralizes the review-action boilerplate: decode body,
// require actor, call into Service, convert errors. Each endpoint supplies
// only the Service call it wants to make.
func (s *Server) handleReview(w http.ResponseWriter, r *http.Request, call func(reviewCtx) (*task.Task, error)) {
	var body reviewReq
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if body.Actor == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "actor required")
		return
	}
	tk, err := call(reviewCtx{id: r.PathValue("id"), actor: body.Actor, req: body})
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, newTaskDTO(tk))
}

// ---------- helpers ---------------------------------------------------------

// decodeJSON is a thin wrapper that rejects unknown fields. Strictness here
// catches typoed request bodies early and makes schema evolution intentional.
func decodeJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return errors.New("empty body")
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// errorBody is the consistent JSON shape for non-2xx responses.
type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, errorBody{Code: code, Message: msg})
}

// writeServiceError maps the well-known task-layer errors to HTTP status
// codes. Anything unknown bubbles up as 500.
func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, task.ErrTaskNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, task.ErrIllegalTransition),
		errors.Is(err, task.ErrStateVersionMismatch),
		errors.Is(err, task.ErrRevisionLimit),
		errors.Is(err, task.ErrTerminal),
		errors.Is(err, task.ErrDuplicateTask):
		writeError(w, http.StatusConflict, "conflict", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}

