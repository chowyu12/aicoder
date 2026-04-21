package worktree

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
)

// DefaultRunner executes a command via os/exec in the given dir and
// returns stdout on success or (combined output, error) on failure.
//
// We deliberately surface stderr inside the error text — git commands
// often explain the cause there (detached HEAD, branch collision, etc.)
// and turning those into part of the error makes debug easier without
// forcing every caller to juggle two byte slices.
func DefaultRunner(ctx context.Context, dir, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.Bytes(), fmt.Errorf("%s %v (in %s): %w: %s",
			name, args, dir, err, stderr.String())
	}
	return stdout.Bytes(), nil
}
