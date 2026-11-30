package runner

import (
	"context"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
)

const graphCommitEvidenceTimeout = 8 * time.Second

func observeGraphCommitEvidence(ctx context.Context, sink *artifacts.Sink, evidence *actors.GraphCommitEvidence, resources provision.ScenarioResources, endpoints []string) {
	ctx, cancel := context.WithTimeout(ctx, graphCommitEvidenceTimeout)
	defer cancel()
	scopes := provision.AssignmentMap(resources)
	probeSink := sink.Scoped()
	defer probeSink.DisableWrites()
	_, _ = runOperationBounded(ctx, func(stageCtx context.Context) error {
		probeCtx, cancel := context.WithTimeout(stageCtx, graphCommitEvidenceTimeout-time.Second)
		defer cancel()
		report, present := evidence.Probe(probeCtx, scopes, endpoints)
		if !present {
			return nil
		}
		_, err := probeSink.WriteJSON("oracle/graph-commit-evidence.json", report)
		return err
	})
}
