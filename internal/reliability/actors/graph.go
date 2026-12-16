package actors

import (
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/protobuf/types/known/structpb"
)

type EventRecorder interface {
	RecordActorEvent(ctx context.Context, event ActorEvent) error
}

type OperationBudgetRecorder interface {
	ReserveActorOperation(ctx context.Context, actorID, operation string) (context.Context, func(), error)
}

type ActorEvent struct {
	Type        string             `json:"type"`
	ActorID     string             `json:"actorId"`
	GroupName   string             `json:"groupName"`
	Sequence    int64              `json:"sequence,omitempty"`
	Transaction oracle.Transaction `json:"transaction,omitempty"`
	Payload     map[string]any     `json:"payload,omitempty"`
}

const maxEvidenceTransactionOperations = 16

// EvidenceSafeActorEvent projects graph workload evidence to diagnostics only.
// Original request identities and operations remain available to the in-memory
// oracle but must not reach either artifact or database event storage.
func EvidenceSafeActorEvent(event ActorEvent) ActorEvent {
	safe := event
	safe.Transaction = EvidenceSafeTransaction(event.Transaction)
	var keys []string
	switch event.Type {
	case "graph-transaction-commit-retry":
		keys = []string{"failedAttempt", "retryDelay", "errorCategory"}
	case "graph-transaction-commit-unresolved":
		keys = []string{"errorCategory"}
	case "graph-transaction-acknowledged", "graph-transaction-failed":
		keys = []string{"class", "transactionLatencyMs"}
	case "graph-read-check":
		keys = []string{"ok", "simulated", "targetActorId", "readLatencyMs", "reauthenticated", "reauthenticationRetryFailed", "class"}
	case "actor-reauthentication-attempted", "actor-reauthentication-failed", "actor-reauthenticated":
		keys = []string{"targetActorId", "class"}
	}
	if keys != nil {
		safe.Payload = make(map[string]any, len(keys)+3)
		for _, key := range keys {
			if value, present := event.Payload[key]; present {
				safe.Payload[key] = value
			}
		}
	}
	if n := len(event.Transaction.Operations); n > 0 {
		if keys == nil {
			safe.Payload = make(map[string]any, len(event.Payload)+3)
			for key, value := range event.Payload {
				safe.Payload[key] = value
			}
		}
		safe.Payload["operationCount"] = n
		safe.Payload["operationPropertiesRedacted"] = true
		if n > maxEvidenceTransactionOperations {
			safe.Payload["operationsTruncated"] = true
		}
	}
	return safe
}

func EvidenceSafeTransaction(tx oracle.Transaction) oracle.Transaction {
	safe := tx
	if len(tx.Operations) <= maxEvidenceTransactionOperations {
		safe.Operations = make([]oracle.Operation, len(tx.Operations))
		for index, operation := range tx.Operations {
			safe.Operations[index] = evidenceSafeOperation(operation)
		}
		return safe
	}
	keepHead := maxEvidenceTransactionOperations / 2
	keepTail := maxEvidenceTransactionOperations - keepHead
	safe.Operations = make([]oracle.Operation, 0, maxEvidenceTransactionOperations)
	for _, operation := range tx.Operations[:keepHead] {
		safe.Operations = append(safe.Operations, evidenceSafeOperation(operation))
	}
	for _, operation := range tx.Operations[len(tx.Operations)-keepTail:] {
		safe.Operations = append(safe.Operations, evidenceSafeOperation(operation))
	}
	return safe
}

func evidenceSafeOperation(operation oracle.Operation) oracle.Operation {
	return oracle.Operation{Type: operation.Type}
}

func EvidenceSafeTransactionSummary(tx oracle.Transaction) map[string]any {
	operationTypes := map[string]int{}
	for _, operation := range tx.Operations {
		operationTypes[string(operation.Type)]++
	}
	return map[string]any{
		"actorId":                     tx.ActorID,
		"sequence":                    tx.Sequence,
		"acknowledged":                tx.Acknowledged,
		"operationCount":              len(tx.Operations),
		"operationTypes":              operationTypes,
		"errorClass":                  tx.ErrorClass,
		"operationPropertiesRedacted": true,
		"operationsTruncated":         len(tx.Operations) > maxEvidenceTransactionOperations,
	}
}

type GraphProfile struct {
	Transaction GraphTransactionProfile `json:"transaction"`
	Retry       RetryProfile            `json:"retry"`
	Checks      GraphChecksProfile      `json:"checks"`
}

type GraphTransactionProfile struct {
	OperationsPerTransaction OperationBudget             `json:"operationsPerTransaction"`
	OperationMix             map[string]OperationProfile `json:"operationMix"`
	FallbackOperation        string                      `json:"fallbackOperation"`
	DataModel                DataModelProfile            `json:"dataModel"`
}

type OperationBudget struct {
	Min int `json:"min"`
	Max int `json:"max"`
}

type OperationProfile struct {
	Weight                int  `json:"weight"`
	MaxPerTransaction     int  `json:"maxPerTransaction"`
	RequiresExistingNode  bool `json:"requiresExistingNode"`
	RequiresExistingNodes int  `json:"requiresExistingNodes"`
}

type DataModelProfile struct {
	NodeLabels       []string `json:"nodeLabels"`
	EdgeTypes        []string `json:"edgeTypes"`
	NodePayloadBytes int      `json:"nodePayloadBytes"`
}

type RetryProfile struct {
	MaxAttempts    int           `json:"maxAttempts"`
	InitialBackoff spec.Duration `json:"initialBackoff"`
	MaxBackoff     spec.Duration `json:"maxBackoff"`
	RetryOn        []string      `json:"retryOn"`
}

type GraphChecksProfile struct {
	ReadAfterWrite ReadAfterWriteProfile `json:"readAfterWrite"`
}

type ReadAfterWriteProfile struct {
	Enabled            bool          `json:"enabled"`
	SampleEveryCommits int           `json:"sampleEveryCommits"`
	MaxAttempts        int           `json:"maxAttempts"`
	Backoff            spec.Duration `json:"backoff"`
}

type KnownState struct {
	Nodes []string        `json:"nodes"`
	Edges map[string]bool `json:"edges"`
}

func DefaultGraphProfile() GraphProfile {
	return GraphProfile{Transaction: GraphTransactionProfile{OperationsPerTransaction: OperationBudget{Min: 1, Max: 1}, OperationMix: map[string]OperationProfile{"createNode": {Weight: 1, MaxPerTransaction: 1}}, FallbackOperation: "createNode", DataModel: DataModelProfile{NodeLabels: []string{"Node"}, EdgeTypes: []string{"LINKS_TO"}}}, Retry: RetryProfile{MaxAttempts: 1}}
}

func GraphProfileFromBehavior(behavior map[string]any) (GraphProfile, error) {
	profile := DefaultGraphProfile()
	raw, err := json.Marshal(behavior)
	if err != nil {
		return GraphProfile{}, err
	}
	if err := json.Unmarshal(raw, &profile); err != nil {
		return GraphProfile{}, err
	}
	if profile.Transaction.OperationsPerTransaction.Min <= 0 {
		profile.Transaction.OperationsPerTransaction.Min = 1
	}
	if profile.Transaction.OperationsPerTransaction.Max < profile.Transaction.OperationsPerTransaction.Min {
		profile.Transaction.OperationsPerTransaction.Max = profile.Transaction.OperationsPerTransaction.Min
	}
	if len(profile.Transaction.OperationMix) == 0 {
		profile.Transaction.OperationMix = map[string]OperationProfile{"createNode": {Weight: 1, MaxPerTransaction: profile.Transaction.OperationsPerTransaction.Max}}
	}
	if profile.Transaction.FallbackOperation == "" {
		profile.Transaction.FallbackOperation = "createNode"
	}
	if profile.Transaction.DataModel.NodePayloadBytes < 0 || profile.Transaction.DataModel.NodePayloadBytes > 1<<20 {
		return GraphProfile{}, fmt.Errorf("transaction.dataModel.nodePayloadBytes must be between 0 and %d", 1<<20)
	}
	if len(profile.Transaction.DataModel.NodeLabels) == 0 {
		profile.Transaction.DataModel.NodeLabels = []string{"Node"}
	}
	if len(profile.Transaction.DataModel.EdgeTypes) == 0 {
		profile.Transaction.DataModel.EdgeTypes = []string{"LINKS_TO"}
	}
	return profile, nil
}

func GenerateGraphTransaction(actorID string, seed int64, sequence int64, profile GraphProfile, state KnownState) oracle.Transaction {
	rng := rand.New(rand.NewSource(seed + sequence*7919))
	budget := profile.Transaction.OperationsPerTransaction.Min
	if max := profile.Transaction.OperationsPerTransaction.Max; max > budget {
		budget += rng.Intn(max - budget + 1)
	}
	working := cloneKnownState(state)
	perType := map[oracle.OperationType]int{}
	tx := oracle.Transaction{ActorID: actorID, Sequence: sequence, Acknowledged: true}
	for len(tx.Operations) < budget {
		selected, ok := selectPossibleOperation(rng, profile, working, perType)
		if !ok {
			break
		}
		op := buildOperation(rng, actorID, sequence, len(tx.Operations), selected, profile, &working)
		tx.Operations = append(tx.Operations, op)
		perType[selected]++
	}
	return tx
}

func ApplyAcknowledged(state *KnownState, tx oracle.Transaction) {
	if !tx.Acknowledged {
		return
	}
	if state.Edges == nil {
		state.Edges = map[string]bool{}
	}
	for _, op := range tx.Operations {
		switch op.Type {
		case oracle.OperationCreateNode:
			state.Nodes = append(state.Nodes, op.NodeID)
		case oracle.OperationCreateEdge:
			state.Edges[op.FromID+"->"+op.ToID] = true
		}
	}
}

func ClassifyError(err error) string {
	if err == nil {
		return ""
	}
	if isUnauthenticatedError(err) {
		return "authentication"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case containsAny(msg, "unavailable", "connection refused", "deadline exceeded", "server preface", "context canceled", "canceled"):
		return "unavailable"
	case containsAny(msg, "transient", "timeout", "temporarily"):
		return "transient"
	default:
		return "permanent"
	}
}

type GraphActor struct {
	GroupName  string
	Index      int
	ID         string
	Seed       int64
	Rate       spec.RateSpec
	Profile    GraphProfile
	Recorder   EventRecorder
	Assignment provision.ActorAssignment

	mu           sync.Mutex
	state        KnownState
	sequence     int64
	transactions []oracle.Transaction
	cancel       context.CancelFunc
	done         chan struct{}
}

func NewGraphActor(group spec.ResolvedActorGroup, index int, seed int64, rate spec.RateSpec, recorder EventRecorder) (*GraphActor, error) {
	profile, err := GraphProfileFromBehavior(group.Profile.Behavior)
	if err != nil {
		return nil, err
	}
	return &GraphActor{GroupName: group.Name, Index: index, ID: fmt.Sprintf("%s-%d", group.Name, index), Seed: seed, Rate: rate, Profile: profile, Recorder: recorder, state: KnownState{Edges: map[string]bool{}}}, nil
}

func (a *GraphActor) Start(ctx context.Context) error {
	a.mu.Lock()
	if a.done != nil {
		a.mu.Unlock()
		return nil
	}
	child, cancel := context.WithCancel(ctx)
	a.cancel = cancel
	a.done = make(chan struct{})
	a.mu.Unlock()
	if a.Recorder != nil {
		_ = a.Recorder.RecordActorEvent(ctx, ActorEvent{Type: "actor-started", ActorID: a.ID, GroupName: a.GroupName})
	}
	go a.loop(child)
	return nil
}

func (a *GraphActor) UpdateRate(ctx context.Context, rate spec.RateSpec) error {
	a.mu.Lock()
	a.Rate = rate
	a.mu.Unlock()
	if a.Recorder != nil {
		return a.Recorder.RecordActorEvent(ctx, ActorEvent{Type: "actor-rate-updated", ActorID: a.ID, GroupName: a.GroupName, Payload: map[string]any{"commitsPerSecond": rate.CommitsPerSecond, "queriesPerSecond": rate.QueriesPerSecond}})
	}
	return nil
}

func (a *GraphActor) Stop(ctx context.Context) error {
	a.mu.Lock()
	cancel := a.cancel
	done := a.done
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if a.Recorder != nil {
		return a.Recorder.RecordActorEvent(ctx, ActorEvent{Type: "actor-stopped", ActorID: a.ID, GroupName: a.GroupName})
	}
	return nil
}

func (a *GraphActor) Transactions() []oracle.Transaction {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]oracle.Transaction(nil), a.transactions...)
}

func (a *GraphActor) loop(ctx context.Context) {
	defer close(a.done)
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	lastCommit := time.Now()
	lastRead := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			commitInterval, readInterval := a.intervals()
			if commitInterval > 0 && now.Sub(lastCommit) >= commitInterval {
				opCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				a.commit(opCtx)
				cancel()
				lastCommit = now
			}
			if readInterval > 0 && now.Sub(lastRead) >= readInterval {
				opCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				a.read(opCtx)
				cancel()
				lastRead = now
			}
		}
	}
}

func (a *GraphActor) intervals() (time.Duration, time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var commitInterval time.Duration
	if a.Rate.CommitsPerSecond > 0 {
		commitInterval = time.Duration(float64(time.Second) / a.Rate.CommitsPerSecond)
	}
	var readInterval time.Duration
	if a.Rate.QueriesPerSecond > 0 {
		readInterval = time.Duration(float64(time.Second) / a.Rate.QueriesPerSecond)
	}
	return commitInterval, readInterval
}

func (a *GraphActor) commit(ctx context.Context) {
	operationCtx, release, err := reserveActorOperation(ctx, a.Recorder, a.ID, "graph-commit")
	if err != nil {
		return
	}
	defer release()
	a.mu.Lock()
	a.sequence++
	tx := GenerateGraphTransaction(a.ID, a.Seed, a.sequence, a.Profile, a.state)
	a.mu.Unlock()
	transactionStart := time.Now()
	if err := a.executeRealTransaction(operationCtx, tx); err != nil {
		latencyMS := float64(time.Since(transactionStart).Microseconds()) / 1000
		tx.Acknowledged = false
		tx.ErrorClass = ClassifyError(err)
		if a.Recorder != nil {
			_ = a.Recorder.RecordActorEvent(ctx, ActorEvent{Type: "graph-transaction-failed", ActorID: a.ID, GroupName: a.GroupName, Sequence: tx.Sequence, Transaction: tx, Payload: map[string]any{"error": err.Error(), "class": tx.ErrorClass, "transactionLatencyMs": latencyMS}})
		}
		return
	}
	latencyMS := float64(time.Since(transactionStart).Microseconds()) / 1000
	a.mu.Lock()
	ApplyAcknowledged(&a.state, tx)
	a.transactions = append(a.transactions, tx)
	a.mu.Unlock()
	if a.Recorder != nil {
		assignment := a.currentAssignment()
		_ = a.Recorder.RecordActorEvent(ctx, ActorEvent{Type: "graph-transaction-acknowledged", ActorID: a.ID, GroupName: a.GroupName, Sequence: tx.Sequence, Transaction: tx, Payload: map[string]any{"spaceId": assignment.SpaceID, "domainId": assignment.DomainID, "daemonAddr": assignment.DaemonAddr, "transactionLatencyMs": latencyMS}})
	}
}

func (a *GraphActor) read(ctx context.Context) {
	operationCtx, release, err := reserveActorOperation(ctx, a.Recorder, a.ID, "graph-read")
	if err != nil {
		return
	}
	defer release()
	assignment := a.currentAssignment()
	if !assignmentCanUseRealClient(assignment) {
		if a.Recorder != nil {
			_ = a.Recorder.RecordActorEvent(ctx, ActorEvent{Type: "graph-read-check", ActorID: a.ID, GroupName: a.GroupName, Payload: map[string]any{"ok": true, "simulated": true}})
		}
		return
	}
	erredAfterReauth := false
	reauthenticated := false
	readStart := time.Now()
	err = a.readOnce(operationCtx, false)
	if shouldReauthenticate(err, a.currentAssignment()) {
		reauthenticated = true
		err = a.readOnce(operationCtx, true)
		erredAfterReauth = err != nil
	}
	payload := map[string]any{"ok": err == nil, "spaceId": assignment.SpaceID, "domainId": assignment.DomainID, "daemonAddr": assignment.DaemonAddr, "targetActorId": a.ID, "readLatencyMs": float64(time.Since(readStart).Microseconds()) / 1000}
	if reauthenticated {
		payload["reauthenticated"] = true
		payload["reauthenticationRetryFailed"] = erredAfterReauth
	}
	if err != nil {
		payload["error"] = err.Error()
		payload["class"] = ClassifyError(err)
	}
	if a.Recorder != nil {
		_ = a.Recorder.RecordActorEvent(ctx, ActorEvent{Type: "graph-read-check", ActorID: a.ID, GroupName: a.GroupName, Payload: payload})
	}
}

func reserveActorOperation(ctx context.Context, recorder EventRecorder, actorID, operation string) (context.Context, func(), error) {
	if limiter, ok := recorder.(OperationBudgetRecorder); ok {
		return limiter.ReserveActorOperation(ctx, actorID, operation)
	}
	return ctx, func() {}, nil
}

func (a *GraphActor) readOnce(ctx context.Context, forceLogin bool) error {
	assignment := a.currentAssignment()
	client, err := a.dialClient(ctx, forceLogin)
	if err != nil {
		return err
	}
	defer client.Close()
	defer a.captureClientTokens(client)
	_, err = client.QueryGQLReadOnly(ctx, assignment.SpaceID, assignment.DomainID, "MATCH (n) RETURN count(n)", 10)
	return err
}

func (a *GraphActor) executeRealTransaction(ctx context.Context, tx oracle.Transaction) error {
	if !assignmentCanUseRealClient(a.currentAssignment()) {
		return nil
	}
	err := a.executeRealTransactionOnce(ctx, tx, false)
	if shouldReauthenticate(err, a.currentAssignment()) {
		if retryErr := a.executeRealTransactionOnce(ctx, tx, true); retryErr != nil {
			return fmt.Errorf("reauthentication retry failed: %w (original error: %v)", retryErr, err)
		}
		return nil
	}
	return err
}

type graphTransactionClient interface {
	BeginIdempotentReadWriteTransaction(ctx context.Context, sessionID, spaceID, domainID, key string) (*mycel.IdempotentTransaction, error)
	CloseTransaction(ctx context.Context, txID string) error
	CreateNode(ctx context.Context, txID string, node *clientv1.NodeCreate) (*clientv1.Node, error)
	UpdateNodeContent(ctx context.Context, txID, nodeID, content string) (*clientv1.Node, error)
	CreateEdge(ctx context.Context, txID string, edge *clientv1.EdgeCreate) (*clientv1.Edge, error)
	CommitIdempotentTransactionWithRetry(ctx context.Context, tx *mycel.IdempotentTransaction, policy mycel.IdempotentCommitRetryPolicy) (*clientv1.CommitTransactionResponse, error)
}

func (a *GraphActor) executeRealTransactionOnce(ctx context.Context, tx oracle.Transaction, forceLogin bool) error {
	assignment := a.currentAssignment()
	client, err := a.dialClient(ctx, forceLogin)
	if err != nil {
		return err
	}
	defer client.Close()
	defer a.captureClientTokens(client)
	sessionID, err := client.OpenSession(ctx, assignment.SpaceID, assignment.DomainID)
	if err != nil {
		return err
	}
	defer func() { _ = client.CloseSession(context.Background(), sessionID) }()
	return a.executeGraphTransaction(ctx, client, assignment, sessionID, tx)
}

func (a *GraphActor) executeGraphTransaction(ctx context.Context, client graphTransactionClient, assignment provision.ActorAssignment, sessionID string, tx oracle.Transaction) error {
	idempotencyKey := graphCommitIdempotencyKey(a.ID, tx.Sequence)
	idempotentTx, err := client.BeginIdempotentReadWriteTransaction(
		ctx,
		sessionID,
		assignment.SpaceID,
		assignment.DomainID,
		idempotencyKey,
	)
	if err != nil {
		return err
	}
	graphTx := idempotentTx.Transaction.GetTransactionId()
	committed := false
	defer func() {
		if !committed {
			_ = client.CloseTransaction(context.Background(), graphTx)
		}
	}()
	for _, op := range tx.Operations {
		props, _ := structpb.NewStruct(op.Properties)
		switch op.Type {
		case oracle.OperationCreateNode:
			nodeID := op.NodeID
			payload, _ := structpb.NewStruct(map[string]any{"text": GraphNodePayloadText(a.ID, tx.Sequence, a.Profile.Transaction.DataModel.NodePayloadBytes)})
			if _, err := client.CreateNode(ctx, graphTx, &clientv1.NodeCreate{NodeId: &nodeID, Labels: []string{op.Label}, Properties: props, Payload: payload}); err != nil {
				return err
			}
		case oracle.OperationUpdateNode:
			if _, err := client.UpdateNodeContent(ctx, graphTx, op.NodeID, GraphNodeUpdateText(a.ID, tx.Sequence)); err != nil {
				return err
			}
		case oracle.OperationCreateEdge:
			if _, err := client.CreateEdge(ctx, graphTx, &clientv1.EdgeCreate{FromNodeId: op.FromID, ToNodeId: op.ToID, Labels: []string{op.EdgeType}, Properties: props}); err != nil {
				return err
			}
		}
	}
	var retryErr error
	commitStarted := time.Now()
	_, err = client.CommitIdempotentTransactionWithRetry(ctx, idempotentTx, mycel.IdempotentCommitRetryPolicy{
		MaxAttempts: a.Profile.Retry.MaxAttempts,
		Retryable: func(commitErr error) bool {
			retryable := graphCommitRetryable(a.Profile.Retry, commitErr)
			if retryable {
				retryErr = commitErr
			}
			return retryable
		},
		Backoff: func(failedAttempt int) time.Duration {
			delay := graphCommitRetryDelay(a.Profile.Retry, failedAttempt)
			if a.Recorder == nil || retryErr == nil {
				return delay
			}
			_ = a.Recorder.RecordActorEvent(ctx, ActorEvent{
				Type:      "graph-transaction-commit-retry",
				ActorID:   a.ID,
				GroupName: a.GroupName,
				Sequence:  tx.Sequence,
				Payload: map[string]any{
					"transactionId":  graphTx,
					"idempotencyKey": idempotencyKey,
					"failedAttempt":  failedAttempt,
					"retryDelay":     delay.String(),
					"errorCategory":  graphCommitRetryCategory(retryErr),
					"error":          retryErr.Error(),
				},
			})
			return delay
		},
	})
	if err != nil {
		if mycel.IsAmbiguousCommitError(err) && a.Recorder != nil {
			if observer, ok := a.Recorder.(ambiguousGraphCommitRecorder); ok {
				budgetMS := int64(-1)
				if deadline, ok := ctx.Deadline(); ok {
					budgetMS = max(0, deadline.Sub(commitStarted).Milliseconds())
				}
				observer.RecordAmbiguousGraphCommit(AmbiguousGraphCommit{
					actorID: a.ID, spaceID: idempotentTx.CommitOptions.SpaceID, domainID: idempotentTx.CommitOptions.DomainID,
					transactionID: graphTx, operationID: idempotentTx.Transaction.GetOperationId(),
					principalID: assignment.PrincipalID, ingressAddr: assignment.DaemonAddr,
					idempotencyKey: idempotentTx.CommitOptions.IdempotencyKey, operationCount: len(tx.Operations),
					sequence: tx.Sequence, commitMS: time.Since(commitStarted).Milliseconds(), budgetAtCommitMS: budgetMS,
				})
			}
			unresolved := tx
			unresolved.Acknowledged = false
			unresolved.ErrorClass = graphCommitRetryCategory(err)
			_ = a.Recorder.RecordActorEvent(ctx, ActorEvent{
				Type:        "graph-transaction-commit-unresolved",
				ActorID:     a.ID,
				GroupName:   a.GroupName,
				Sequence:    tx.Sequence,
				Transaction: unresolved,
				Payload: map[string]any{
					"transactionId":  graphTx,
					"idempotencyKey": idempotencyKey,
					"errorCategory":  graphCommitRetryCategory(err),
					"error":          err.Error(),
				},
			})
		}
		return fmt.Errorf("commit idempotent graph transaction: %w", err)
	}
	committed = true
	return nil
}

// GraphNodeUpdateText is the graph writer's deterministic replacement payload.
func GraphNodeUpdateText(actorID string, sequence int64) string {
	return fmt.Sprintf("updated by %s seq %d", actorID, sequence)
}

// GraphNodePayloadText is the graph writer's deterministic creation payload.
func GraphNodePayloadText(actorID string, sequence int64, targetBytes int) string {
	text := fmt.Sprintf("%s %d", actorID, sequence)
	if targetBytes > len(text) {
		text += strings.Repeat("x", targetBytes-len(text))
	}
	return text
}

func graphCommitIdempotencyKey(actorID string, sequence int64) string {
	return "mycel-lab-graph-" + stableUUID(fmt.Sprintf("%s:%d", actorID, sequence))
}

func graphCommitRetryable(profile RetryProfile, err error) bool {
	if err == nil || !mycel.IsAmbiguousCommitError(err) {
		return false
	}
	category := strings.ToLower(graphCommitRetryCategory(err))
	for _, allowed := range profile.RetryOn {
		if category == strings.ToLower(strings.TrimSpace(allowed)) {
			return true
		}
	}
	return false
}

func graphCommitRetryCategory(err error) string {
	if errors.Is(err, io.EOF) {
		return "unavailable"
	}
	return ClassifyError(err)
}

func graphCommitRetryDelay(profile RetryProfile, failedAttempt int) time.Duration {
	delay := profile.InitialBackoff.Duration
	if delay <= 0 {
		return 0
	}
	maximum := profile.MaxBackoff.Duration
	for exponent := 1; exponent < failedAttempt; exponent++ {
		if maximum > 0 && delay >= maximum {
			return maximum
		}
		if delay >= time.Duration(1<<62) {
			if maximum > 0 {
				return maximum
			}
			return time.Duration(1<<63 - 1)
		}
		delay *= 2
	}
	if maximum > 0 && delay > maximum {
		return maximum
	}
	return delay
}

func (a *GraphActor) dialClient(ctx context.Context, forceLogin bool) (*mycel.Client, error) {
	assignment := a.currentAssignment()
	if forceLogin {
		recordReauthenticationEvent(ctx, a.Recorder, "actor-reauthentication-attempted", a.ID, a.GroupName, map[string]any{"daemonAddr": assignment.DaemonAddr})
	}
	cfg := clientConfigForAssignment(assignment, forceLogin)
	dialOpts := assignment.ApplyTLS(&cfg)
	client, err := mycel.Dial(ctx, cfg, dialOpts...)
	if err != nil {
		if forceLogin {
			recordReauthenticationEvent(ctx, a.Recorder, "actor-reauthentication-failed", a.ID, a.GroupName, map[string]any{"daemonAddr": assignment.DaemonAddr, "error": err.Error(), "class": ClassifyError(err)})
		}
		return nil, err
	}
	if forceLogin {
		a.captureClientTokens(client)
		recordReauthenticationEvent(ctx, a.Recorder, "actor-reauthenticated", a.ID, a.GroupName, map[string]any{"daemonAddr": assignment.DaemonAddr})
	}
	return client, nil
}

func (a *GraphActor) currentAssignment() provision.ActorAssignment {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.Assignment
}

func (a *GraphActor) captureClientTokens(client *mycel.Client) {
	a.mu.Lock()
	defer a.mu.Unlock()
	captureClientTokens(&a.Assignment, client)
}

func selectPossibleOperation(rng *rand.Rand, profile GraphProfile, state KnownState, perType map[oracle.OperationType]int) (oracle.OperationType, bool) {
	mix := profile.Transaction.OperationMix
	selected := weightedOperation(rng, mix)
	if operationPossible(selected, mix[string(selected)], state, perType) {
		return selected, true
	}
	fallback := oracle.OperationType(profile.Transaction.FallbackOperation)
	if operationPossible(fallback, mix[string(fallback)], state, perType) {
		return fallback, true
	}
	keys := make([]string, 0, len(mix))
	for typ := range mix {
		keys = append(keys, typ)
	}
	sort.Strings(keys)
	for _, typ := range keys {
		candidate := oracle.OperationType(typ)
		if operationPossible(candidate, mix[typ], state, perType) {
			return candidate, true
		}
	}
	return "", false
}

func weightedOperation(rng *rand.Rand, mix map[string]OperationProfile) oracle.OperationType {
	keys := make([]string, 0, len(mix))
	for typ := range mix {
		keys = append(keys, typ)
	}
	sort.Strings(keys)
	total := 0
	for _, typ := range keys {
		profile := mix[typ]
		if isV1Operation(oracle.OperationType(typ)) && profile.Weight > 0 {
			total += profile.Weight
		}
	}
	if total <= 0 {
		return oracle.OperationCreateNode
	}
	pick := rng.Intn(total)
	for _, typ := range keys {
		profile := mix[typ]
		if !isV1Operation(oracle.OperationType(typ)) || profile.Weight <= 0 {
			continue
		}
		if pick < profile.Weight {
			return oracle.OperationType(typ)
		}
		pick -= profile.Weight
	}
	return oracle.OperationCreateNode
}

func operationPossible(typ oracle.OperationType, profile OperationProfile, state KnownState, perType map[oracle.OperationType]int) bool {
	if !isV1Operation(typ) {
		return false
	}
	if profile.MaxPerTransaction > 0 && perType[typ] >= profile.MaxPerTransaction {
		return false
	}
	switch typ {
	case oracle.OperationCreateNode:
		return true
	case oracle.OperationUpdateNode:
		return len(state.Nodes) > 0 && (!profile.RequiresExistingNode || len(state.Nodes) >= 1)
	case oracle.OperationCreateEdge:
		required := profile.RequiresExistingNodes
		if required == 0 {
			required = 2
		}
		return len(state.Nodes) >= required
	default:
		return false
	}
}

func buildOperation(rng *rand.Rand, actorID string, sequence int64, index int, typ oracle.OperationType, profile GraphProfile, state *KnownState) oracle.Operation {
	switch typ {
	case oracle.OperationUpdateNode:
		nodeID := state.Nodes[rng.Intn(len(state.Nodes))]
		return oracle.Operation{Type: typ, NodeID: nodeID, Properties: map[string]any{"updatedBy": actorID, "transactionSeq": sequence}}
	case oracle.OperationCreateEdge:
		from := state.Nodes[rng.Intn(len(state.Nodes))]
		to := state.Nodes[rng.Intn(len(state.Nodes))]
		if len(state.Nodes) > 1 {
			for to == from {
				to = state.Nodes[rng.Intn(len(state.Nodes))]
			}
		}
		edgeType := profile.Transaction.DataModel.EdgeTypes[rng.Intn(len(profile.Transaction.DataModel.EdgeTypes))]
		return oracle.Operation{Type: typ, FromID: from, ToID: to, EdgeType: edgeType, Properties: map[string]any{"createdBy": actorID, "transactionSeq": sequence}}
	default:
		nodeID := stableUUID(fmt.Sprintf("%s-node-%d-%d", actorID, sequence, index))
		label := profile.Transaction.DataModel.NodeLabels[rng.Intn(len(profile.Transaction.DataModel.NodeLabels))]
		state.Nodes = append(state.Nodes, nodeID)
		return oracle.Operation{Type: oracle.OperationCreateNode, NodeID: nodeID, Label: label, Properties: map[string]any{"createdBy": actorID, "transactionSeq": sequence}}
	}
}

func stableUUID(value string) string {
	sum := sha1.Sum([]byte(value))
	sum[6] = (sum[6] & 0x0f) | 0x50
	sum[8] = (sum[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
}

func cloneKnownState(in KnownState) KnownState {
	out := KnownState{Nodes: append([]string(nil), in.Nodes...), Edges: map[string]bool{}}
	for key, value := range in.Edges {
		out.Edges[key] = value
	}
	return out
}

func isV1Operation(typ oracle.OperationType) bool {
	return typ == oracle.OperationCreateNode || typ == oracle.OperationUpdateNode || typ == oracle.OperationCreateEdge
}

func containsAny(s string, needles ...string) bool {
	for _, needle := range needles {
		if len(needle) > 0 && contains(s, needle) {
			return true
		}
	}
	return false
}

func contains(s, needle string) bool {
	for i := 0; i+len(needle) <= len(s); i++ {
		if s[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}
