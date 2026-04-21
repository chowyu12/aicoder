// Package plan defines the Plan and ApplyResult contracts exchanged between
// the AI agent and the orchestrator. These types are the single source of
// truth for the two-phase (plan / apply) workflow.
package plan

// TaskKind enumerates the supported task categories. Keep the zero value
// reserved (unspecified is rejected by validation on purpose).
type TaskKind string

const (
	TaskKindBaseCRUD TaskKind = "base_crud"
	TaskKindBFFAPI   TaskKind = "bff_api"
	TaskKindRefactor TaskKind = "refactor"
	TaskKindBugfix   TaskKind = "bugfix"
	TaskKindOther    TaskKind = "other"
)

// FileOp is the kind of change applied to a file.
type FileOp string

const (
	FileOpCreate FileOp = "create"
	FileOpModify FileOp = "modify"
	FileOpDelete FileOp = "delete"
)

// ProtoChangeKind describes a proto-level change.
type ProtoChangeKind string

const (
	ProtoAddMessage ProtoChangeKind = "add_message"
	ProtoAddField   ProtoChangeKind = "add_field"
	ProtoAddRPC     ProtoChangeKind = "add_rpc"
	ProtoAddEnum    ProtoChangeKind = "add_enum"
	ProtoDeprecate  ProtoChangeKind = "deprecate"
)

// Compat signals whether a proto change is backward compatible.
// BREAKING changes MUST trigger an escalated review path.
type Compat string

const (
	CompatBackward Compat = "backward_compatible"
	CompatBreaking Compat = "BREAKING"
)

// DDLKind describes a DDL-level change.
type DDLKind string

const (
	DDLAddColumn   DDLKind = "add_column"
	DDLAddIndex    DDLKind = "add_index"
	DDLAddTable    DDLKind = "add_table"
	DDLAlterColumn DDLKind = "alter_column"
	DDLDropColumn  DDLKind = "drop_column"
)

// FileChange describes one file-level change the agent intends to make.
type FileChange struct {
	Path   string `json:"path"`
	Op     FileOp `json:"op"`
	Reason string `json:"reason"`
	EstLoc int    `json:"est_loc"`
}

// ProtoChange describes a proto-level change with its compatibility class.
type ProtoChange struct {
	File   string          `json:"file"`
	Kind   ProtoChangeKind `json:"kind"`
	Compat Compat          `json:"compat"`
	Detail string          `json:"detail,omitzero"`
}

// DDLChange describes a DDL-level change with the concrete SQL snippet.
type DDLChange struct {
	Table string  `json:"table"`
	Kind  DDLKind `json:"kind"`
	SQL   string  `json:"sql"`
}

// Analysis captures the agent's understanding of the requirement and impact.
type Analysis struct {
	Requirement string   `json:"requirement"`
	ScopeIn     []string `json:"scope_in"`
	ScopeOut    []string `json:"scope_out"`
	Impact      []string `json:"impact"`
}

// TestStrategy lists planned unit / e2e cases and the verification command.
type TestStrategy struct {
	Unit []string `json:"unit"`
	E2E  []string `json:"e2e,omitzero"`
	Cmd  string   `json:"cmd"`
}

// EstimatedTokens is a pre-flight budget estimate; the orchestrator can use
// it for admission control (split task, raise approval level, etc).
type EstimatedTokens struct {
	Plan  int `json:"plan"`
	Apply int `json:"apply"`
}

// Plan is the structured contract produced by the plan phase and consumed by
// the apply phase. It is the single source of truth between the two runs.
type Plan struct {
	Summary              string          `json:"summary"`
	TaskKind             TaskKind        `json:"task_kind"`
	Analysis             Analysis        `json:"analysis"`
	FilesToChange        []FileChange    `json:"files_to_change"`
	ProtoChanges         []ProtoChange   `json:"proto_changes,omitzero"`
	DDLChanges           []DDLChange     `json:"ddl_changes,omitzero"`
	TestStrategy         TestStrategy    `json:"test_strategy"`
	Risks                []string        `json:"risks"`
	Rollback             string          `json:"rollback"`
	Acceptance           []string        `json:"acceptance"`
	QuestionsForReviewer []string        `json:"questions_for_reviewer"`
	EstimatedTokens      EstimatedTokens `json:"estimated_tokens"`
}

// HasBreakingChange reports whether any proto change is BREAKING.
// This is used to gate extra approval.
func (p *Plan) HasBreakingChange() bool {
	for _, c := range p.ProtoChanges {
		if c.Compat == CompatBreaking {
			return true
		}
	}
	return false
}

// ApplyStatus enumerates the top-level outcome of the apply phase.
type ApplyStatus string

const (
	ApplyStatusOK           ApplyStatus = "ok"
	ApplyStatusOutOfScope   ApplyStatus = "out_of_scope"
	ApplyStatusFailed       ApplyStatus = "failed"
)

// TestRun is one recorded test invocation from the apply phase.
type TestRun struct {
	Cmd    string `json:"cmd"`
	Pass   bool   `json:"pass"`
	LogRef string `json:"log_ref,omitzero"`
}

// ApplyResult is the structured contract returned by the apply phase.
type ApplyResult struct {
	Status       ApplyStatus `json:"status"`
	ChangedFiles []string    `json:"changed_files"`
	TestsRun     []TestRun   `json:"tests_run"`
	Notes        string      `json:"notes,omitzero"`
	FollowUps    []string    `json:"follow_ups,omitzero"`
	// Reason is required when Status is out_of_scope or failed.
	Reason string `json:"reason,omitzero"`
}
