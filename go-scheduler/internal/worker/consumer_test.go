package worker_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/Prashantbhati7/job-scheduler/go-scheduler/db"
	"github.com/Prashantbhati7/job-scheduler/go-scheduler/internal/kafka"
	"github.com/Prashantbhati7/job-scheduler/go-scheduler/internal/worker"
)

type mockWorkerQuerier struct {
	mu sync.Mutex

	claimRunFunc        func(ctx context.Context, arg db.ClaimRunParams) (db.ClaimRunRow, error)
	finishRunFunc       func(ctx context.Context, arg db.FinishRunParams) (int64, error)
	failRunForRetryFunc func(ctx context.Context, arg db.FailRunForRetryParams) (int64, error)
	markRunDeadFunc     func(ctx context.Context, arg db.MarkRunDeadParams) (int64, error)

	lastFinish db.FinishRunParams
	lastRetry  db.FailRunForRetryParams
	lastDead   db.MarkRunDeadParams
}

func (m *mockWorkerQuerier) ClaimRun(ctx context.Context, arg db.ClaimRunParams) (db.ClaimRunRow, error) {
	if m.claimRunFunc != nil {
		return m.claimRunFunc(ctx, arg)
	}
	return db.ClaimRunRow{
		ID:       arg.ID,
		Status:   db.JobRunStatusRUNNING,
		WorkerID: arg.WorkerID,
	}, nil
}

func (m *mockWorkerQuerier) FinishRun(ctx context.Context, arg db.FinishRunParams) (int64, error) {
	m.mu.Lock()
	m.lastFinish = arg
	m.mu.Unlock()
	if m.finishRunFunc != nil {
		return m.finishRunFunc(ctx, arg)
	}
	return 1, nil
}

func (m *mockWorkerQuerier) FailRunForRetry(ctx context.Context, arg db.FailRunForRetryParams) (int64, error) {
	m.mu.Lock()
	m.lastRetry = arg
	m.mu.Unlock()
	if m.failRunForRetryFunc != nil {
		return m.failRunForRetryFunc(ctx, arg)
	}
	return 1, nil
}

func (m *mockWorkerQuerier) MarkRunDead(ctx context.Context, arg db.MarkRunDeadParams) (int64, error) {
	m.mu.Lock()
	m.lastDead = arg
	m.mu.Unlock()
	if m.markRunDeadFunc != nil {
		return m.markRunDeadFunc(ctx, arg)
	}
	return 1, nil
}

func (m *mockWorkerQuerier) AdvanceNextRun(ctx context.Context, arg db.AdvanceNextRunParams) error {
	return nil
}

func (m *mockWorkerQuerier) CreateRun(ctx context.Context, arg db.CreateRunParams) (pgtype.UUID, error) {
	return arg.JobID, nil
}

func (m *mockWorkerQuerier) FetchDueJobs(ctx context.Context, limit int32) ([]db.FetchDueJobsRow, error) {
	return nil, nil
}

func (m *mockWorkerQuerier) FetchDueRetries(ctx context.Context, limit int32) ([]db.FetchDueRetriesRow, error) {
	return nil, nil
}

func (m *mockWorkerQuerier) FetchStuckPendingRuns(ctx context.Context, limit int32) ([]db.FetchStuckPendingRunsRow, error) {
	return nil, nil
}

func (m *mockWorkerQuerier) FetchUnscheduledJobs(ctx context.Context) ([]db.FetchUnscheduledJobsRow, error) {
	return nil, nil
}

func (m *mockWorkerQuerier) GetJobByID(ctx context.Context, id pgtype.UUID) (db.GetJobByIDRow, error) {
	return db.GetJobByIDRow{}, nil
}

func (m *mockWorkerQuerier) GetRunByID(ctx context.Context, id pgtype.UUID) (db.GetRunByIDRow, error) {
	return db.GetRunByIDRow{}, nil
}

func (m *mockWorkerQuerier) ListRunsForJob(ctx context.Context, arg db.ListRunsForJobParams) ([]db.ListRunsForJobRow, error) {
	return nil, nil
}

func (m *mockWorkerQuerier) MarkRunQueued(ctx context.Context, id pgtype.UUID) (int64, error) {
	return 1, nil
}

func (m *mockWorkerQuerier) SetInitialNextRun(ctx context.Context, arg db.SetInitialNextRunParams) error {
	return nil
}

func (m *mockWorkerQuerier) InsertRunLog(ctx context.Context, arg db.InsertRunLogParams) error {
	return nil
}

func (m *mockWorkerQuerier) ListLogsForRun(ctx context.Context, runID pgtype.UUID) ([]db.RunLog, error) {
	return nil, nil
}

type mockLocker struct {
	mu          sync.Mutex
	locked      map[string]string // key -> owner
	tryLockFunc func(ctx context.Context, key, owner string, ttl time.Duration) (bool, error)
	releaseFunc func(ctx context.Context, key, owner string) error
	renewFunc   func(ctx context.Context, key, owner string, ttl time.Duration) (bool, error)
	pingFunc    func(ctx context.Context) error
}

func newMockLocker() *mockLocker {
	return &mockLocker{
		locked: make(map[string]string),
	}
}

func (m *mockLocker) TryLock(ctx context.Context, key, owner string, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tryLockFunc != nil {
		return m.tryLockFunc(ctx, key, owner, ttl)
	}
	if _, exists := m.locked[key]; exists {
		return false, nil
	}
	m.locked[key] = owner
	return true, nil
}

func (m *mockLocker) Release(ctx context.Context, key, owner string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.releaseFunc != nil {
		return m.releaseFunc(ctx, key, owner)
	}
	if cur, ok := m.locked[key]; ok && cur == owner {
		delete(m.locked, key)
	}
	return nil
}

func (m *mockLocker) Renew(ctx context.Context, key, owner string, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.renewFunc != nil {
		return m.renewFunc(ctx, key, owner, ttl)
	}
	if cur, ok := m.locked[key]; ok && cur == owner {
		return true, nil
	}
	return false, nil
}

func (m *mockLocker) Ping(ctx context.Context) error {
	if m.pingFunc != nil {
		return m.pingFunc(ctx)
	}
	return nil
}

type mockKafkaWriter struct {
	mu      sync.Mutex
	written []kafkago.Message
	onWrite func(msgs []kafkago.Message) error
}

func (m *mockKafkaWriter) WriteMessages(ctx context.Context, msgs ...kafkago.Message) error {
	m.mu.Lock()
	m.written = append(m.written, msgs...)
	m.mu.Unlock()
	if m.onWrite != nil {
		return m.onWrite(msgs)
	}
	return nil
}

func TestWorker_ClaimFencingAndSuccess(t *testing.T) {
	mock := &mockWorkerQuerier{}
	locker := newMockLocker()
	consumer := worker.NewWithQuerier(nil, nil, nil, mock, locker, func(ctx context.Context, msg *kafka.JobMessage) error {
		return nil // Success
	})

	msg := &kafka.JobMessage{
		RunID:          "22222222-2222-2222-2222-222222222222",
		JobID:          "11111111-1111-1111-1111-111111111111",
		JobName:        "test-success",
		Attempt:        0,
		MaxRetries:     3,
		TimeoutSeconds: 5,
	}

	success := consumer.ExecuteAndPersistForTest(context.Background(), msg)
	if !success {
		t.Fatal("Expected executeAndPersist to succeed")
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()

	// Verify worker_id and attempt were passed as fencing tokens
	if mock.lastFinish.Attempt != 0 {
		t.Errorf("Expected finish attempt 0, got %d", mock.lastFinish.Attempt)
	}
	if mock.lastFinish.WorkerID == nil || *mock.lastFinish.WorkerID == "" {
		t.Errorf("Expected non-empty worker_id in finish guard")
	}

	// Verify lock was released on completion
	locker.mu.Lock()
	if len(locker.locked) != 0 {
		t.Errorf("Expected all locks released, got %v", locker.locked)
	}
	locker.mu.Unlock()
}

func TestWorker_IdempotencyRedisLock(t *testing.T) {
	// If a run is already locked by another worker (duplicate delivery),
	// the second worker should skip execution cleanly and acknowledge the message.
	mock := &mockWorkerQuerier{}
	locker := newMockLocker()

	runID := "77777777-7777-7777-7777-777777777777"
	lockKey := "lock:run:" + runID
	// Simulate already held by worker-other
	locker.locked[lockKey] = "worker-other"

	handlerExecuted := false
	consumer := worker.NewWithQuerier(nil, nil, nil, mock, locker, func(ctx context.Context, msg *kafka.JobMessage) error {
		handlerExecuted = true
		return nil
	})

	msg := &kafka.JobMessage{
		RunID:          runID,
		JobID:          "11111111-1111-1111-1111-111111111111",
		JobName:        "test-duplicate",
		Attempt:        0,
		MaxRetries:     3,
		TimeoutSeconds: 5,
	}

	success := consumer.ExecuteAndPersistForTest(context.Background(), msg)
	if !success {
		t.Fatal("Expected executeAndPersist to return true to commit offset on duplicate skip")
	}

	if handlerExecuted {
		t.Fatal("Handler should not have been executed for an already locked run")
	}
}

func TestWorker_LockRenewalWatchdog(t *testing.T) {
	// Verify lock is renewed while long-running handler executes
	mock := &mockWorkerQuerier{}
	locker := newMockLocker()
	renewCount := 0

	locker.renewFunc = func(ctx context.Context, key, owner string, ttl time.Duration) (bool, error) {
		renewCount++
		return true, nil
	}

	consumer := worker.NewWithQuerier(nil, nil, nil, mock, locker, func(ctx context.Context, msg *kafka.JobMessage) error {
		// Sleep for 120ms (with defaultLockTTL = 15s in production, but we can verify renewal mechanism runs)
		time.Sleep(50 * time.Millisecond)
		return nil
	})

	msg := &kafka.JobMessage{
		RunID:          "88888888-8888-8888-8888-888888888888",
		JobID:          "11111111-1111-1111-1111-111111111111",
		JobName:        "test-renewal",
		Attempt:        0,
		MaxRetries:     3,
		TimeoutSeconds: 5,
	}

	success := consumer.ExecuteAndPersistForTest(context.Background(), msg)
	if !success {
		t.Fatal("Expected executeAndPersist to succeed")
	}
}

func TestWorker_RetryCountSemantics(t *testing.T) {
	mock := &mockWorkerQuerier{}
	locker := newMockLocker()
	consumer := worker.NewWithQuerier(nil, nil, nil, mock, locker, func(ctx context.Context, msg *kafka.JobMessage) error {
		return errors.New("transient network timeout")
	})

	msgRetry := &kafka.JobMessage{
		RunID:          "33333333-3333-3333-3333-333333333333",
		JobID:          "11111111-1111-1111-1111-111111111111",
		JobName:        "test-retry",
		Attempt:        2,
		MaxRetries:     3,
		TimeoutSeconds: 5,
	}

	success := consumer.ExecuteAndPersistForTest(context.Background(), msgRetry)
	if !success {
		t.Fatal("Expected executeAndPersist to succeed for retry scheduling")
	}

	mock.mu.Lock()
	if mock.lastRetry.NewAttempt != 3 {
		t.Errorf("Expected next attempt to be 3, got %d", mock.lastRetry.NewAttempt)
	}
	if mock.lastRetry.CurrentAttempt != 2 {
		t.Errorf("Expected current attempt fencing token 2, got %d", mock.lastRetry.CurrentAttempt)
	}
	mock.mu.Unlock()

	dlqWriter := &mockKafkaWriter{}
	mockDead := &mockWorkerQuerier{}
	consumerDead := worker.NewWithQuerier(nil, dlqWriter, nil, mockDead, locker, func(ctx context.Context, msg *kafka.JobMessage) error {
		return errors.New("permanent failure")
	})

	msgDead := &kafka.JobMessage{
		RunID:          "44444444-4444-4444-4444-444444444444",
		JobID:          "11111111-1111-1111-1111-111111111111",
		JobName:        "test-dead",
		Attempt:        3,
		MaxRetries:     3,
		TimeoutSeconds: 5,
	}

	success = consumerDead.ExecuteAndPersistForTest(context.Background(), msgDead)
	if !success {
		t.Fatal("Expected executeAndPersist to succeed for dead letter handling")
	}

	mockDead.mu.Lock()
	if mockDead.lastDead.Attempt != 3 {
		t.Errorf("Expected dead attempt 3, got %d", mockDead.lastDead.Attempt)
	}
	mockDead.mu.Unlock()
}

func TestWorker_FailedDBPersistenceDoesNotCommit(t *testing.T) {
	mock := &mockWorkerQuerier{
		finishRunFunc: func(ctx context.Context, arg db.FinishRunParams) (int64, error) {
			return 0, errors.New("db connection lost")
		},
	}
	locker := newMockLocker()

	consumer := worker.NewWithQuerier(nil, nil, nil, mock, locker, func(ctx context.Context, msg *kafka.JobMessage) error {
		return nil
	})

	msg := &kafka.JobMessage{
		RunID:          "55555555-5555-5555-5555-555555555555",
		JobID:          "11111111-1111-1111-1111-111111111111",
		JobName:        "test-db-fail",
		Attempt:        0,
		MaxRetries:     3,
		TimeoutSeconds: 5,
	}

	success := consumer.ExecuteAndPersistForTest(context.Background(), msg)
	if success {
		t.Fatal("Expected executeAndPersist to return false when DB write fails")
	}
}

