package v1

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	contracts "github.com/hatchet-dev/hatchet/internal/services/shared/proto/v1"
	v1repo "github.com/hatchet-dev/hatchet/pkg/repository"
)

func TestAdminV1NewTriggerOpt_ScheduleTimeoutOverride(t *testing.T) {
	svc := &AdminServiceImpl{}
	tenantID := uuid.New()

	t.Run("extracts valid override", func(t *testing.T) {
		opt, err := svc.newTriggerOpt(context.Background(), tenantID, &contracts.TriggerWorkflowRunRequest{
			WorkflowName:       "my-queue",
			Input:              []byte(`{}`),
			AdditionalMetadata: []byte(`{"hatchet__schedule_timeout":"75s"}`),
		})
		require.NoError(t, err)
		require.NotNil(t, opt.ScheduleTimeout)
		assert.Equal(t, "75s", *opt.ScheduleTimeout)
	})

	t.Run("returns TriggerOptInvalidArgumentError on invalid override", func(t *testing.T) {
		opt, err := svc.newTriggerOpt(context.Background(), tenantID, &contracts.TriggerWorkflowRunRequest{
			WorkflowName:       "my-queue",
			Input:              []byte(`{}`),
			AdditionalMetadata: []byte(`{"hatchet__schedule_timeout":"bogus"}`),
		})
		require.Error(t, err)
		assert.Nil(t, opt)
		var invalidErr *v1repo.TriggerOptInvalidArgumentError
		assert.ErrorAs(t, err, &invalidErr)
	})
}
