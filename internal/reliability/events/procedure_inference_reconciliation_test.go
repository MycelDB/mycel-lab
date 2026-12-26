package events

import "testing"

func TestProcedureInferenceFailureCategory(t *testing.T) {
	tests := []struct {
		name    string
		message string
		want    string
	}{
		{
			name:    "vector index readiness",
			message: "workspace intelligence access is not ready: ensure vector index: context deadline exceeded",
			want:    "vector_index_readiness",
		},
		{name: "authorization", message: "inference authorization denied", want: "authorization"},
		{name: "leadership", message: "no leader available", want: "leadership_unavailable"},
		{name: "deadline", message: "context deadline exceeded", want: "deadline_exceeded"},
		{name: "dependency", message: "service is not ready", want: "dependency_unavailable"},
		{name: "unknown", message: "an unclassified failure", want: "other_pre_provider_failure"},
		{name: "missing", message: "  ", want: "failure_reason_unavailable"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := procedureInferenceFailureCategory(tt.message); got != tt.want {
				t.Fatalf("procedureInferenceFailureCategory(%q) = %q, want %q", tt.message, got, tt.want)
			}
		})
	}
}
