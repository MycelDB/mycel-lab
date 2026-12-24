package events

import (
	"context"
	"errors"
	"github.com/MycelDB/mycel-lab/internal/reliability/semanticbench"
)

func (r *DriverRuntime) executeSemanticScaling(_ context.Context, _ map[string]any) (semanticbench.Report, error) {
	return semanticbench.Report{}, errors.New("semantic scaling requires the managed retrieval benchmark harness")
}
