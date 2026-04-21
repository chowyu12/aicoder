package task

import (
	"errors"
	"testing"
)

func TestNext_HappyPath(t *testing.T) {
	cases := []struct {
		from TaskState
		evt  Event
		to   TaskState
	}{
		{StateCreated, EvtEnqueue, StateQueued},
		{StateQueued, EvtWorkerPick, StatePlanning},
		{StatePlanning, EvtPlanOK, StatePlanReady},
		{StatePlanReady, EvtApprove, StateApproved},
		{StatePlanReady, EvtReject, StateRejected},
		{StatePlanReady, EvtRevise, StateRevising},
		{StateRevising, EvtPlanOK, StatePlanReady},
		{StateApproved, EvtWorkerPick, StateApplying},
		{StateApplying, EvtApplyOK, StateSelfTesting},
		{StateApplying, EvtApplyOutScope, StatePlanReady},
		{StateApplying, EvtApplyErr, StateFailed},
		{StateSelfTesting, EvtTestPass, StateMRCreating},
		{StateSelfTesting, EvtTestFail, StateApplying},
		{StateMRCreating, EvtMROK, StateDone},
	}
	for _, c := range cases {
		got, err := Next(c.from, c.evt)
		if err != nil {
			t.Errorf("%s -%s-> ?: unexpected err %v", c.from, c.evt, err)
			continue
		}
		if got != c.to {
			t.Errorf("%s -%s-> %s (want %s)", c.from, c.evt, got, c.to)
		}
	}
}

func TestNext_CancelFromAnyNonTerminal(t *testing.T) {
	nonTerminal := []TaskState{
		StateCreated, StateQueued, StatePlanning, StatePlanReady,
		StateRevising, StateApproved, StateApplying, StateSelfTesting, StateMRCreating,
	}
	for _, s := range nonTerminal {
		got, err := Next(s, EvtCancel)
		if err != nil {
			t.Errorf("cancel from %s: %v", s, err)
			continue
		}
		if got != StateCancelled {
			t.Errorf("cancel from %s: got %s", s, got)
		}
	}
}

func TestNext_CancelFromTerminalRejected(t *testing.T) {
	for _, s := range []TaskState{StateDone, StateRejected, StateFailed, StateCancelled} {
		if _, err := Next(s, EvtCancel); !errors.Is(err, ErrTerminal) {
			t.Errorf("cancel from %s should fail with ErrTerminal, got %v", s, err)
		}
	}
}

func TestNext_IllegalTransitionsRejected(t *testing.T) {
	bad := []struct {
		from TaskState
		evt  Event
	}{
		{StateCreated, EvtApprove},
		{StateQueued, EvtPlanOK},
		{StateApplying, EvtApprove},
		{StatePlanReady, EvtApplyOK},
		{StateDone, EvtReject},
		{StateFailed, EvtApprove},
	}
	for _, b := range bad {
		if _, err := Next(b.from, b.evt); !errors.Is(err, ErrIllegalTransition) {
			t.Errorf("%s +%s should be illegal, got %v", b.from, b.evt, err)
		}
	}
}

func TestCanTransition(t *testing.T) {
	if !CanTransition(StatePlanReady, EvtApprove) {
		t.Error("plan_ready+approve must be legal")
	}
	if CanTransition(StatePlanReady, EvtApplyOK) {
		t.Error("plan_ready+apply_ok must be illegal")
	}
}
