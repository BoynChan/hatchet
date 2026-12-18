package repository

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	v1contracts "github.com/hatchet-dev/hatchet/internal/services/shared/proto/v1"
	"github.com/hatchet-dev/hatchet/pkg/constants"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
)

func Test_meteredTaskCount(t *testing.T) {
	step := &sqlcv1.ListStepsByWorkflowVersionIdsRow{ActionId: "wf:step"}
	onFailure := &sqlcv1.ListStepsByWorkflowVersionIdsRow{ActionId: "wf:on-failure", JobKind: sqlcv1.JobKindONFAILURE}
	orchestrator := &sqlcv1.ListStepsByWorkflowVersionIdsRow{ActionId: "wf:orchestrator", IsDagOrchestrator: true}
	target := "wf:step"

	tests := []struct {
		name   string
		tuple  triggerTuple
		steps  []*sqlcv1.ListStepsByWorkflowVersionIdsRow
		expect int
	}{
		{"single task", triggerTuple{}, []*sqlcv1.ListStepsByWorkflowVersionIdsRow{step}, 1},
		{"dag without operator", triggerTuple{}, []*sqlcv1.ListStepsByWorkflowVersionIdsRow{step, step, onFailure}, 3},
		{"operator dag start", triggerTuple{}, []*sqlcv1.ListStepsByWorkflowVersionIdsRow{step, step, onFailure, orchestrator}, 3},
		{"operator dag step", triggerTuple{targetActionId: &target}, []*sqlcv1.ListStepsByWorkflowVersionIdsRow{step, step, onFailure, orchestrator}, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expect, meteredTaskCount(tt.tuple, tt.steps))
		})
	}
}

func Test_cleanAdditionalMetadataTableTest(t *testing.T) {

	tests := []struct {
		name               string
		additionalMetadata []byte
		expected           map[string]interface{}
	}{

		{
			name:               "empty",
			additionalMetadata: []byte(""),
			expected:           map[string]interface{}{},
		},
		{
			name:               "null",
			additionalMetadata: []byte("null"),
			expected:           map[string]interface{}{},
		},
		{
			name:               "valid",
			additionalMetadata: []byte(`{"key":"value"}`),
			expected:           map[string]interface{}{"key": "value"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			actual := cleanAdditionalMetadata(test.additionalMetadata)
			assert.Equal(t, test.expected, actual)
		})
	}
}

func Test_ensureTraceparent_creates_when_absent(t *testing.T) {
	wfRunID := uuid.New()
	meta := []byte(`{"key":"value"}`)

	result := ensureTraceparent(meta, wfRunID)

	var m map[string]interface{}
	require.NoError(t, json.Unmarshal(result, &m))

	tp, ok := m["traceparent"].(string)
	require.True(t, ok, "traceparent must be set")

	traceID, spanID, ok := parseW3CTraceparent(tp)
	require.True(t, ok)

	expectedTraceID := hex.EncodeToString(DeriveWorkflowRunTraceID(wfRunID))
	expectedSpanID := hex.EncodeToString(DeriveWorkflowRunSpanID(wfRunID))

	assert.Equal(t, expectedTraceID, traceID)
	assert.Equal(t, expectedSpanID, spanID)
	assert.Equal(t, "value", m["key"], "existing metadata preserved")
}

func Test_ensureTraceparent_inherits_when_present(t *testing.T) {
	wfRunID := uuid.New()
	sdkTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	sdkSpanID := "00f067aa0ba902b7"

	meta, _ := json.Marshal(map[string]string{
		"traceparent": "00-" + sdkTraceID + "-" + sdkSpanID + "-01",
	})

	result := ensureTraceparent(meta, wfRunID)

	var m map[string]interface{}
	require.NoError(t, json.Unmarshal(result, &m))

	tp, ok := m["traceparent"].(string)
	require.True(t, ok)

	gotTraceID, gotSpanID, ok := parseW3CTraceparent(tp)
	require.True(t, ok)

	assert.Equal(t, sdkTraceID, gotTraceID,
		"trace_id from SDK is preserved")
	assert.Equal(t, sdkSpanID, gotSpanID,
		"span_id from SDK is preserved (not overwritten)")
	assert.Nil(t, m["hatchet__traceparent_parent_span_id"],
		"no separate parent span_id key stored")
}

func TestParseScheduleTimeoutOverride(t *testing.T) {
	tests := []struct {
		name    string
		meta    string
		want    string
		wantNil bool
		wantErr bool
	}{
		{name: "empty metadata", meta: "", wantNil: true},
		{name: "whitespace metadata", meta: "   ", wantNil: true},
		{name: "null metadata", meta: "null", wantNil: true},
		{name: "invalid json deferred to ValidateJSONB", meta: "{bad", wantNil: true},
		{name: "absent key", meta: `{"caller":"chat-image"}`, wantNil: true},
		{name: "valid seconds", meta: `{"hatchet__schedule_timeout":"60s"}`, want: "60s"},
		{name: "valid minutes", meta: `{"hatchet__schedule_timeout":"5m"}`, want: "5m"},
		{name: "valid compound", meta: `{"hatchet__schedule_timeout":"1m30s"}`, want: "1m30s"},
		{name: "valid millis", meta: `{"hatchet__schedule_timeout":"1500ms"}`, want: "1500ms"},
		{name: "non-string value", meta: `{"hatchet__schedule_timeout":60}`, wantErr: true},
		{name: "null value", meta: `{"hatchet__schedule_timeout":null}`, wantErr: true},
		{name: "empty string", meta: `{"hatchet__schedule_timeout":""}`, wantErr: true},
		{name: "zero duration", meta: `{"hatchet__schedule_timeout":"0s"}`, wantErr: true},
		{name: "negative duration", meta: `{"hatchet__schedule_timeout":"-30s"}`, wantErr: true},
		{name: "missing unit", meta: `{"hatchet__schedule_timeout":"60"}`, wantErr: true},
		{name: "legacy day unit rejected", meta: `{"hatchet__schedule_timeout":"1d"}`, wantErr: true},
		{name: "overflow duration rejected", meta: `{"hatchet__schedule_timeout":"9999999999999h"}`, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseScheduleTimeoutOverride([]byte(tc.meta))
			if tc.wantErr {
				require.Error(t, err)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			if tc.wantNil {
				assert.Nil(t, got)
			} else {
				require.NotNil(t, got)
				assert.Equal(t, tc.want, *got)
			}
		})
	}
}

func TestNewTriggerTaskData_ScheduleTimeoutOverride(t *testing.T) {
	repo := &sharedRepository{}
	tenantID := uuid.New()

	t.Run("extracts valid override and preserves metadata", func(t *testing.T) {
		meta := `{"caller":"chat-image","` + constants.ScheduleTimeoutKey.String() + `":"45s"}`
		data, err := repo.NewTriggerTaskData(context.Background(), tenantID, &v1contracts.TriggerWorkflowRequest{
			Name:               "my-queue",
			Input:              "{}",
			AdditionalMetadata: &meta,
		}, nil)
		require.NoError(t, err)
		require.NotNil(t, data.ScheduleTimeout)
		assert.Equal(t, "45s", *data.ScheduleTimeout)
		assert.JSONEq(t, meta, string(data.AdditionalMetadata))
	})

	t.Run("nil when absent", func(t *testing.T) {
		meta := `{"caller":"creator-image"}`
		data, err := repo.NewTriggerTaskData(context.Background(), tenantID, &v1contracts.TriggerWorkflowRequest{
			Name:               "my-queue",
			Input:              "{}",
			AdditionalMetadata: &meta,
		}, nil)
		require.NoError(t, err)
		assert.Nil(t, data.ScheduleTimeout)
	})

	t.Run("rejects invalid override as TriggerOptInvalidArgumentError", func(t *testing.T) {
		meta := `{"` + constants.ScheduleTimeoutKey.String() + `":"0s"}`
		data, err := repo.NewTriggerTaskData(context.Background(), tenantID, &v1contracts.TriggerWorkflowRequest{
			Name:               "my-queue",
			Input:              "{}",
			AdditionalMetadata: &meta,
		}, nil)
		require.Error(t, err)
		assert.Nil(t, data)
		var invalidErr *TriggerOptInvalidArgumentError
		assert.ErrorAs(t, err, &invalidErr)
	})

	t.Run("parent metadata override does not leak into child runs", func(t *testing.T) {
		parentMeta := []byte(`{"caller":"chat-image","` + constants.ScheduleTimeoutKey.String() + `":"45s"}`)
		childMeta := injectParentIDs(nil, parentMeta, uuid.New(), uuid.New())
		got, err := ParseScheduleTimeoutOverride(childMeta)
		require.NoError(t, err)
		assert.Nil(t, got)
	})
}

func TestResolveTaskScheduleTimeout(t *testing.T) {
	step := &sqlcv1.ListStepsByIdsRow{ScheduleTimeout: "30m"}
	orchestrator := &sqlcv1.ListStepsByIdsRow{ScheduleTimeout: "72h", IsDagOrchestrator: true}
	override := "60s"
	invalid := "bad"

	assert.Equal(t, "60s", resolveTaskScheduleTimeout(step, CreateTaskOpts{ScheduleTimeout: &override}))
	assert.Equal(t, "90s", resolveTaskScheduleTimeout(step, CreateTaskOpts{
		AdditionalMetadata: []byte(`{"hatchet__schedule_timeout":"90s"}`),
	}))
	assert.Equal(t, "30m", resolveTaskScheduleTimeout(step, CreateTaskOpts{}))
	assert.Equal(t, "30m", resolveTaskScheduleTimeout(step, CreateTaskOpts{ScheduleTimeout: &invalid}))
	assert.Equal(t, "72h", resolveTaskScheduleTimeout(orchestrator, CreateTaskOpts{ScheduleTimeout: &override}))
}
