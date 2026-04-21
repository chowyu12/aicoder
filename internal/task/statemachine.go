package task

// transitionKey indexes the transition table by (state, event). Using a typed
// struct key (as opposed to a string concatenation) makes the table
// impossible to misspell at compile time.
type transitionKey struct {
	From  TaskState
	Event Event
}

// transition records the target state for a (from, event) pair.
// Kept minimal on purpose — any guard logic belongs in the Service layer
// where the Task is in scope, not in the pure state machine.
type transition struct {
	To TaskState
}

// transitionTable is the single source of truth for legal transitions.
// The map is package-private and immutable after init; Service looks up via
// Next().
//
// Diagram:
//
//	created ─enqueue─► queued ─worker_pick─► planning ─┬─plan_ok─► plan_ready ─┬─approve─► approved ─worker_pick─► applying
//	                                                    │                        ├─reject──► rejected (terminal)
//	                                                    │                        └─revise──► revising ─plan_ok─► plan_ready
//	                                                    └─plan_err──► failed (terminal)
//	applying ─┬─apply_ok───────────► self_testing ─┬─test_pass─► mr_creating ─mr_ok─► done (terminal)
//	           │                                    └─test_fail─► applying (self-heal)
//	           ├─apply_out_of_scope─► plan_ready (back for reassessment)
//	           └─apply_err──────────► failed (terminal)
//	ANY (non-terminal) ─cancel─► cancelled (terminal)
var transitionTable = map[transitionKey]transition{
	{StateCreated, EvtEnqueue}:          {StateQueued},
	{StateQueued, EvtWorkerPick}:        {StatePlanning},
	{StatePlanning, EvtPlanOK}:          {StatePlanReady},
	{StatePlanning, EvtPlanErr}:         {StateFailed},
	{StatePlanReady, EvtApprove}:        {StateApproved},
	{StatePlanReady, EvtReject}:         {StateRejected},
	{StatePlanReady, EvtRevise}:         {StateRevising},
	{StateRevising, EvtPlanOK}:          {StatePlanReady},
	{StateRevising, EvtPlanErr}:         {StateFailed},
	{StateApproved, EvtWorkerPick}:      {StateApplying},
	{StateApplying, EvtApplyOK}:         {StateSelfTesting},
	{StateApplying, EvtApplyOutScope}:   {StatePlanReady},
	{StateApplying, EvtApplyErr}:        {StateFailed},
	{StateSelfTesting, EvtTestPass}:     {StateMRCreating},
	{StateSelfTesting, EvtTestFail}:     {StateApplying},
	{StateMRCreating, EvtMROK}:          {StateDone},
}

// Next returns the target state for a (from, event) pair, or
// ErrIllegalTransition if the pair is not in the table.
//
// Cancel is handled as a universal edge against any non-terminal state —
// we special-case it here to avoid polluting the transitionTable with N
// cancel rows that would all do the same thing.
func Next(from TaskState, event Event) (TaskState, error) {
	if event == EvtCancel {
		if from.IsTerminal() {
			return "", ErrTerminal
		}
		return StateCancelled, nil
	}
	t, ok := transitionTable[transitionKey{From: from, Event: event}]
	if !ok {
		return "", ErrIllegalTransition
	}
	return t.To, nil
}

// CanTransition is a sugar helper for UIs that want to grey out buttons.
func CanTransition(from TaskState, event Event) bool {
	_, err := Next(from, event)
	return err == nil
}
