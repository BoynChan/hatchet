package task

import (
	"github.com/google/uuid"

	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
)

type completionAttempt struct {
	id               int64
	insertedAtMicros int64
	retry            int32
}

func completionMetricWorker(released *sqlcv1.ReleaseTasksRow, reportedWorker uuid.UUID) uuid.UUID {
	// Runtime presence distinguishes an early slot release from a redelivered
	// completion. Both can have a nil runtime worker, but only the former counts.
	if released == nil || !released.HadRuntime || !released.IsCurrentRetry || released.IsDagOrchestrator {
		return uuid.Nil
	}
	if released.WorkerID != uuid.Nil {
		return released.WorkerID
	}
	return reportedWorker
}

type failureAttempt struct {
	id    int64
	retry int32
}

type failureQueueIndex struct {
	byAttempt map[failureAttempt]string
	byTaskID  map[int64]string
}

func indexReleasedTaskQueues(released []*sqlcv1.ReleaseTasksRow) failureQueueIndex {
	idx := failureQueueIndex{
		byAttempt: make(map[failureAttempt]string, len(released)),
		byTaskID:  make(map[int64]string, len(released)),
	}
	for _, row := range released {
		if row == nil || row.Queue == "" {
			continue
		}
		idx.byAttempt[failureAttempt{id: row.ID, retry: row.RetryCount}] = row.Queue
		if row.IsCurrentRetry || idx.byTaskID[row.ID] == "" {
			idx.byTaskID[row.ID] = row.Queue
		}
	}
	return idx
}

func (idx failureQueueIndex) queueFor(taskID int64, retry int32) string {
	if q := idx.byAttempt[failureAttempt{id: taskID, retry: retry}]; q != "" {
		return q
	}
	if q := idx.byTaskID[taskID]; q != "" {
		return q
	}
	return "unknown"
}
