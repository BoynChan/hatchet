//go:build !e2e && !load && !rampup && !integration

package signal

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	msgqueue "github.com/hatchet-dev/hatchet/internal/msgqueue"
	"github.com/hatchet-dev/hatchet/pkg/integrations/metrics/prometheus"
	v1 "github.com/hatchet-dev/hatchet/pkg/repository"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
)

type recordingMQ struct {
	msgqueue.MessageQueue
	mu       sync.Mutex
	messages []*msgqueue.Message
}

func (r *recordingMQ) SendMessage(_ context.Context, _ msgqueue.Queue, msg *msgqueue.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, msg)
	return nil
}

type recordingPubSub struct {
	msgqueue.PubSub
	mu             sync.Mutex
	tenantMessages []*msgqueue.Message
}

func (r *recordingPubSub) Pub(_ context.Context, topic msgqueue.Topic, msg *msgqueue.Message) error {
	if topic.Kind() == msgqueue.TopicKindTenantStream {
		r.mu.Lock()
		r.tenantMessages = append(r.tenantMessages, msg)
		r.mu.Unlock()
	}
	return nil
}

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

func TestSignalTasksCreated_SkipsTenantStreamByDefault(t *testing.T) {
	tenantID := uuid.New()
	task := &v1.V1TaskWithPayload{
		V1Task: &sqlcv1.V1Task{
			ID:            101,
			TenantID:      tenantID,
			WorkflowRunID: uuid.New(),
			ExternalID:    uuid.New(),
			Queue:         "test-queue",
			InitialState:  sqlcv1.V1TaskInitialStateQUEUED,
			InsertedAt:    pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true},
		},
		Payload: []byte(`{"prompt":"hello"}`),
	}

	mq := &recordingMQ{}
	ps := &recordingPubSub{}
	repo := &fakeRepo{
		tenantRepo: &fakeTenantRepo{
			tenant: &sqlcv1.Tenant{ID: tenantID},
		},
	}
	l := zerolog.Nop()
	pubBuf := msgqueue.NewMQPubBuffer(mq)
	defer pubBuf.Stop()

	signaler := NewOLAPSignaler(mq, ps, repo, &l, pubBuf, prometheus.NewGate(nil, false, &l))

	// Default: SERVER_PUBLISH_CREATED_TASK_TENANT_STREAM unset -> must not publish created-task to tenant stream.
	t.Setenv("SERVER_PUBLISH_CREATED_TASK_TENANT_STREAM", "")
	err := signaler.SignalTasksCreated(context.Background(), tenantID, []*v1.V1TaskWithPayload{task})
	require.NoError(t, err)
	assert.Empty(t, ps.tenantMessages, "created-task tenant stream broadcast should be skipped by default")

	// Enabled via env: must publish created-task to tenant stream.
	t.Setenv("SERVER_PUBLISH_CREATED_TASK_TENANT_STREAM", "true")
	err = signaler.SignalTasksCreated(context.Background(), tenantID, []*v1.V1TaskWithPayload{task})
	require.NoError(t, err)
	require.Len(t, ps.tenantMessages, 1, "created-task tenant stream broadcast should be published when enabled")
	assert.Equal(t, msgqueue.MsgIDCreatedTask, ps.tenantMessages[0].ID)
}

func collectCreateFailureCounts(t *testing.T, tenantID uuid.UUID) map[string]float64 {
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

func TestSignalTasksCreatedAndFailed_RecordsQueueFailures(t *testing.T) {
	tenantID := uuid.New()
	now := pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}
	tasks := []*v1.V1TaskWithPayload{
		{
			V1Task: &sqlcv1.V1Task{
				ID:            201,
				TenantID:      tenantID,
				WorkflowRunID: uuid.New(),
				ExternalID:    uuid.New(),
				Queue:         "queue-create-a",
				InitialState:  sqlcv1.V1TaskInitialStateFAILED,
				InsertedAt:    now,
			},
		},
		{
			V1Task: &sqlcv1.V1Task{
				ID:            202,
				TenantID:      tenantID,
				WorkflowRunID: uuid.New(),
				ExternalID:    uuid.New(),
				Queue:         "queue-create-b",
				InitialState:  sqlcv1.V1TaskInitialStateFAILED,
				InsertedAt:    now,
			},
		},
		{
			V1Task: &sqlcv1.V1Task{
				ID:            203,
				TenantID:      tenantID,
				WorkflowRunID: uuid.New(),
				ExternalID:    uuid.New(),
				Queue:         "",
				InitialState:  sqlcv1.V1TaskInitialStateFAILED,
				InsertedAt:    now,
			},
		},
	}

	mq := &recordingMQ{}
	ps := &recordingPubSub{}
	repo := &fakeRepo{
		tenantRepo: &fakeTenantRepo{
			tenant: &sqlcv1.Tenant{ID: tenantID},
		},
	}
	l := zerolog.Nop()
	pubBuf := msgqueue.NewMQPubBuffer(mq)
	defer pubBuf.Stop()

	signaler := NewOLAPSignaler(mq, ps, repo, &l, pubBuf, prometheus.NewGate(nil, false, &l))
	err := signaler.signalTasksCreatedAndFailed(context.Background(), tenantID, tasks)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(prometheus.TenantFailedTasks.WithLabelValues(tenantID.String())) == 3
	}, 2*time.Second, 10*time.Millisecond)

	require.Equal(t, map[string]float64{
		"queue-create-a|create": 1,
		"queue-create-b|create": 1,
		"unknown|create":        1,
	}, collectCreateFailureCounts(t, tenantID))
}

func TestSignalTasksCreatedAndFailed_RespectsPrometheusGate(t *testing.T) {
	tenantID := uuid.New()
	now := pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}
	tasks := []*v1.V1TaskWithPayload{
		{
			V1Task: &sqlcv1.V1Task{
				ID:            301,
				TenantID:      tenantID,
				WorkflowRunID: uuid.New(),
				ExternalID:    uuid.New(),
				Queue:         "queue-gated",
				InitialState:  sqlcv1.V1TaskInitialStateFAILED,
				InsertedAt:    now,
			},
		},
	}

	mq := &recordingMQ{}
	ps := &recordingPubSub{}
	repo := &fakeRepo{
		tenantRepo: &fakeTenantRepo{
			tenant: &sqlcv1.Tenant{ID: tenantID},
		},
	}
	l := zerolog.Nop()
	pubBuf := msgqueue.NewMQPubBuffer(mq)
	defer pubBuf.Stop()

	gateCalled := make(chan struct{}, 1)
	disabledGate := prometheus.NewGate(func(_ context.Context, _ uuid.UUID) (bool, error) {
		select {
		case gateCalled <- struct{}{}:
		default:
		}
		return false, nil
	}, true, &l)

	beforeGlobal := testutil.ToFloat64(prometheus.FailedTasks)
	signaler := NewOLAPSignaler(mq, ps, repo, &l, pubBuf, disabledGate)
	err := signaler.signalTasksCreatedAndFailed(context.Background(), tenantID, tasks)
	require.NoError(t, err)

	select {
	case <-gateCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for prometheus gate check")
	}

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(prometheus.FailedTasks) >= beforeGlobal+1
	}, 2*time.Second, 10*time.Millisecond)
	require.Empty(t, collectCreateFailureCounts(t, tenantID))
}
