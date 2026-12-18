package task

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/hatchet/internal/msgqueue"
	"github.com/hatchet-dev/hatchet/internal/services/controllers/olap/signal"
	"github.com/hatchet-dev/hatchet/pkg/integrations/metrics/prometheus"
	v1 "github.com/hatchet-dev/hatchet/pkg/repository"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
)

type fakeTenantRepo struct {
	v1.TenantRepository
	tenant *sqlcv1.Tenant
}

func (f *fakeTenantRepo) GetTenantByID(_ context.Context, _ uuid.UUID) (*sqlcv1.Tenant, error) {
	return f.tenant, nil
}

type fakePayloadStore struct {
	v1.PayloadStoreRepository
}

func (f *fakePayloadStore) PayloadConsolidationEnabled() bool {
	return false
}

type fakeRepo struct {
	v1.Repository
	tenantRepo v1.TenantRepository
}

func (f *fakeRepo) Tenant() v1.TenantRepository {
	return f.tenantRepo
}

func (f *fakeRepo) Payloads() v1.PayloadStoreRepository {
	return &fakePayloadStore{}
}

type fakePubSub struct {
	msgqueue.PubSub
}

func (f *fakePubSub) Pub(_ context.Context, _ msgqueue.Topic, _ *msgqueue.Message) error {
	return nil
}

func newFailTestController(tenantID uuid.UUID, gate *prometheus.Gate) (*TasksControllerImpl, func()) {
	mq := &fakeMQ{}
	ps := &fakePubSub{}
	l := zerolog.Nop()
	repo := &fakeRepo{
		tenantRepo: &fakeTenantRepo{
			tenant: &sqlcv1.Tenant{ID: tenantID},
		},
	}
	pubBuf := msgqueue.NewMQPubBuffer(mq)
	signaler := signal.NewOLAPSignaler(mq, ps, repo, &l, pubBuf, gate)

	tc := &TasksControllerImpl{
		mq:        mq,
		pubsub:    ps,
		pubBuffer: pubBuf,
		l:         &l,
		repov1:    repo,
		signaler:  signaler,
		promGate:  gate,
	}
	return tc, pubBuf.Stop
}

func operatorStepChildRow(id int64, retry int32, queue string, currentRetry bool) *sqlcv1.ReleaseTasksRow {
	workflowRunID := uuid.New()
	parentExternalID := workflowRunID
	return &sqlcv1.ReleaseTasksRow{
		ID:                   id,
		ExternalID:           uuid.New(),
		WorkflowRunID:        workflowRunID,
		Queue:                queue,
		RetryCount:           retry,
		IsCurrentRetry:       currentRetry,
		ParentTaskID:         pgtype.Int8{Int64: 999, Valid: true},
		ParentTaskInsertedAt: pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true},
		ParentTaskExternalID: &parentExternalID,
	}
}

func collectFailureMetricCounts(t *testing.T, tenantID uuid.UUID) map[string]float64 {
	t.Helper()
	families, err := promclient.DefaultGatherer.Gather()
	require.NoError(t, err)

	counts := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != "hatchet_task_failures_total" {
			continue
		}
		for _, metric := range family.Metric {
			var tenant, queue, reason string
			for _, label := range metric.Label {
				switch label.GetName() {
				case "tenant_id":
					tenant = label.GetValue()
				case "queue":
					queue = label.GetValue()
				case "reason":
					reason = label.GetValue()
				}
			}
			if tenant == tenantID.String() {
				counts[queue+"|"+reason] = metric.GetCounter().GetValue()
			}
		}
	}
	return counts
}

func TestCompletionMetricWorker(t *testing.T) {
	worker, other := uuid.New(), uuid.New()
	for _, tt := range []struct {
		name     string
		row      *sqlcv1.ReleaseTasksRow
		reported uuid.UUID
		want     uuid.UUID
	}{
		{"normal_runtime_wins", &sqlcv1.ReleaseTasksRow{HadRuntime: true, IsCurrentRetry: true, WorkerID: worker}, other, worker},
		{"early_slot_release", &sqlcv1.ReleaseTasksRow{HadRuntime: true, IsCurrentRetry: true}, worker, worker},
		{"redelivery", &sqlcv1.ReleaseTasksRow{IsCurrentRetry: true}, worker, uuid.Nil},
		{"stale_retry", &sqlcv1.ReleaseTasksRow{HadRuntime: true, WorkerID: worker}, worker, uuid.Nil},
		{"orchestrator", &sqlcv1.ReleaseTasksRow{HadRuntime: true, IsCurrentRetry: true, IsDagOrchestrator: true}, worker, uuid.Nil},
		{"old_message_without_worker", &sqlcv1.ReleaseTasksRow{HadRuntime: true, IsCurrentRetry: true}, uuid.Nil, uuid.Nil},
	} {
		t.Run(tt.name, func(t *testing.T) { require.Equal(t, tt.want, completionMetricWorker(tt.row, tt.reported)) })
	}
}

func TestIndexReleasedTaskQueues(t *testing.T) {
	idx := indexReleasedTaskQueues([]*sqlcv1.ReleaseTasksRow{
		nil,
		{ID: 1, RetryCount: 0, Queue: "queue-stale", IsCurrentRetry: false},
		{ID: 1, RetryCount: 1, Queue: "queue-current", IsCurrentRetry: true},
		{ID: 2, RetryCount: 0, Queue: ""},
	})

	require.Equal(t, "queue-stale", idx.queueFor(1, 0))
	require.Equal(t, "queue-current", idx.queueFor(1, 1))
	require.Equal(t, "queue-current", idx.queueFor(1, 2))
	require.Equal(t, "unknown", idx.queueFor(2, 0))
	require.Equal(t, "unknown", idx.queueFor(99, 0))
}

func TestProcessFailTasksResponse_RecordsQueueFailuresForTerminalTasksOnly(t *testing.T) {
	tenantID := uuid.New()
	l := zerolog.Nop()
	tc, stop := newFailTestController(tenantID, prometheus.NewGate(nil, false, &l))
	defer stop()

	res := &v1.FailTasksResponse{
		FinalizedTaskResponse: &v1.FinalizedTaskResponse{
			ReleasedTasks: []*sqlcv1.ReleaseTasksRow{
				// Standard terminal failure with internal event.
				{ID: 1, RetryCount: 0, Queue: "queue-alpha", IsCurrentRetry: true},
				// Retried task: must not count as a terminal failure.
				{ID: 2, RetryCount: 0, Queue: "queue-alpha", IsCurrentRetry: false},
				// Operator step child with no internal event: must count once.
				operatorStepChildRow(3, 1, "queue-beta", true),
				// Operator step child that also has an internal event: must not double-count.
				operatorStepChildRow(4, 0, "queue-beta", true),
				// Stale retry of an operator step child: must be skipped.
				operatorStepChildRow(5, 0, "queue-beta", false),
				// Retried operator step child: must be skipped.
				operatorStepChildRow(6, 0, "queue-beta", true),
			},
			InternalEvents: []v1.InternalTaskEvent{
				{TenantID: tenantID, TaskID: 1, RetryCount: 0, EventType: sqlcv1.V1TaskEventTypeFAILED},
				{TenantID: tenantID, TaskID: 2, RetryCount: 0, EventType: sqlcv1.V1TaskEventTypeFAILED},
				{TenantID: tenantID, TaskID: 4, RetryCount: 0, EventType: sqlcv1.V1TaskEventTypeFAILED},
				// Event without a matching ReleasedTasks row falls back to "unknown".
				{TenantID: tenantID, TaskID: 7, RetryCount: 0, EventType: sqlcv1.V1TaskEventTypeFAILED},
			},
		},
		RetriedTasks: []v1.RetriedTask{
			{TaskIdInsertedAtRetryCount: &v1.TaskIdInsertedAtRetryCount{Id: 2, RetryCount: 0}, IsAppError: false},
			{TaskIdInsertedAtRetryCount: &v1.TaskIdInsertedAtRetryCount{Id: 6, RetryCount: 0}, IsAppError: false},
		},
	}

	err := tc.processFailTasksResponse(context.Background(), tenantID, res, prometheus.TaskFailureReasonExecution)
	require.NoError(t, err)

	got := collectFailureMetricCounts(t, tenantID)
	require.Equal(t, map[string]float64{
		"queue-alpha|execution": 1,
		"queue-beta|execution":  2,
		"unknown|execution":     1,
	}, got)

	// Per-queue totals reconcile with TenantFailedTasks.
	var total float64
	for _, v := range got {
		total += v
	}
	require.Equal(t, testutil.ToFloat64(prometheus.TenantFailedTasks.WithLabelValues(tenantID.String())), total)
	require.Equal(t, 1.0, testutil.ToFloat64(prometheus.TenantRetriedTasks.WithLabelValues(tenantID.String())))
}

func TestProcessFailTasksResponse_RecordsTimeoutAndReassignmentReasons(t *testing.T) {
	tenantID := uuid.New()
	l := zerolog.Nop()
	tc, stop := newFailTestController(tenantID, prometheus.NewGate(nil, false, &l))
	defer stop()

	timeoutRes := &v1.FailTasksResponse{
		FinalizedTaskResponse: &v1.FinalizedTaskResponse{
			ReleasedTasks: []*sqlcv1.ReleaseTasksRow{
				{ID: 10, RetryCount: 0, Queue: "queue-timeout", IsCurrentRetry: true},
			},
			InternalEvents: []v1.InternalTaskEvent{
				{TenantID: tenantID, TaskID: 10, RetryCount: 0, EventType: sqlcv1.V1TaskEventTypeFAILED},
			},
		},
	}
	require.NoError(t, tc.processFailTasksResponse(context.Background(), tenantID, timeoutRes, prometheus.TaskFailureReasonTimeout))

	reassignRes := &v1.FailTasksResponse{
		FinalizedTaskResponse: &v1.FinalizedTaskResponse{
			ReleasedTasks: []*sqlcv1.ReleaseTasksRow{
				{ID: 11, RetryCount: 2, Queue: "queue-reassign", IsCurrentRetry: true},
			},
			InternalEvents: []v1.InternalTaskEvent{
				{TenantID: tenantID, TaskID: 11, RetryCount: 2, EventType: sqlcv1.V1TaskEventTypeFAILED},
			},
		},
	}
	require.NoError(t, tc.processFailTasksResponse(context.Background(), tenantID, reassignRes, prometheus.TaskFailureReasonReassignment))

	require.Equal(t, map[string]float64{
		"queue-timeout|timeout":       1,
		"queue-reassign|reassignment": 1,
	}, collectFailureMetricCounts(t, tenantID))
}

func TestProcessFailTasksResponse_RespectsPrometheusGate(t *testing.T) {
	tenantID := uuid.New()
	l := zerolog.Nop()
	disabledGate := prometheus.NewGate(func(_ context.Context, _ uuid.UUID) (bool, error) {
		return false, nil
	}, true, &l)
	tc, stop := newFailTestController(tenantID, disabledGate)
	defer stop()

	beforeGlobal := testutil.ToFloat64(prometheus.FailedTasks)
	res := &v1.FailTasksResponse{
		FinalizedTaskResponse: &v1.FinalizedTaskResponse{
			ReleasedTasks: []*sqlcv1.ReleaseTasksRow{
				{ID: 20, RetryCount: 0, Queue: "queue-gated", IsCurrentRetry: true},
			},
			InternalEvents: []v1.InternalTaskEvent{
				{TenantID: tenantID, TaskID: 20, RetryCount: 0, EventType: sqlcv1.V1TaskEventTypeFAILED},
			},
		},
	}

	require.NoError(t, tc.processFailTasksResponse(context.Background(), tenantID, res, prometheus.TaskFailureReasonExecution))
	require.Equal(t, beforeGlobal+1, testutil.ToFloat64(prometheus.FailedTasks))
	require.Empty(t, collectFailureMetricCounts(t, tenantID))
}
