package httpapi

import (
	"encoding/json"
	"time"

	"github.com/chowyu12/aicoder/internal/task"
)

// taskDTO is the on-the-wire shape of a task. We keep it distinct from
// task.Task so the domain type and the API contract can evolve
// independently:
//
//   - Field names are snake_case per the repo's API convention.
//   - Timestamps are RFC3339 strings (JSON users expect these; time.Time's
//     default marshal is fine, but naming it explicitly documents intent).
//   - Large blobs (PlanJSON, ApplyResultJSON) are surfaced as raw JSON so
//     the client can parse them without double-decoding.
//   - Prompt is echoed as-is for Review UIs. If it ever becomes too large
//     in real workloads, add a ?fields=prompt opt-in.
type taskDTO struct {
	ID              string            `json:"id"`
	Repo            string            `json:"repo"`
	BaseRef         string            `json:"base_ref"`
	Kind            string            `json:"kind"`
	Title           string            `json:"title"`
	Prompt          string            `json:"prompt"`
	State           string            `json:"state"`
	StateVersion    int64             `json:"state_version"`
	Revision        int               `json:"revision"`
	PlanJSON        json.RawMessage   `json:"plan_json,omitempty"`
	PlanSessionID   string            `json:"plan_session_id,omitempty"`
	ApplyResultJSON json.RawMessage   `json:"apply_result_json,omitempty"`
	FailReason      string            `json:"fail_reason,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
	HeartbeatAt     *time.Time        `json:"heartbeat_at,omitempty"`
}

func newTaskDTO(t *task.Task) taskDTO {
	if t == nil {
		return taskDTO{}
	}
	return taskDTO{
		ID:              t.ID,
		Repo:            t.Repo,
		BaseRef:         t.BaseRef,
		Kind:            t.Kind,
		Title:           t.Title,
		Prompt:          t.Prompt,
		State:           string(t.State),
		StateVersion:    t.StateVersion,
		Revision:        t.Revision,
		PlanJSON:        t.PlanJSON,
		PlanSessionID:   t.PlanSessionID,
		ApplyResultJSON: t.ApplyResultJSON,
		FailReason:      t.FailReason,
		Metadata:        t.Metadata,
		CreatedAt:       t.CreatedAt,
		UpdatedAt:       t.UpdatedAt,
		HeartbeatAt:     t.HeartbeatAt,
	}
}

// eventDTO mirrors task.TaskEvent. Payload is raw JSON because we don't
// want to commit to a fixed shape — each event type has its own conventions.
type eventDTO struct {
	ID      int64           `json:"id"`
	TaskID  string          `json:"task_id"`
	From    string          `json:"from"`
	To      string          `json:"to"`
	Event   string          `json:"event"`
	Actor   string          `json:"actor"`
	At      time.Time       `json:"at"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

func newEventDTO(e *task.TaskEvent) eventDTO {
	if e == nil {
		return eventDTO{}
	}
	return eventDTO{
		ID:      e.ID,
		TaskID:  e.TaskID,
		From:    string(e.From),
		To:      string(e.To),
		Event:   string(e.Event),
		Actor:   e.Actor,
		At:      e.At,
		Payload: e.Payload,
	}
}
