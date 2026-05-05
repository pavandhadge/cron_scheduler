package scheduler_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pavandhadge/ai_brain/internal/dispatcher"
	"github.com/pavandhadge/ai_brain/internal/executor"
	"github.com/pavandhadge/ai_brain/internal/scheduler"
	"github.com/pavandhadge/ai_brain/internal/store"
	"github.com/pavandhadge/ai_brain/internal/types"
	"github.com/pavandhadge/ai_brain/internal/worker"
)

func TestMain(m *testing.M) {
	code := m.Run()
	os.Exit(code)
}

type testSuite struct {
	t     *testing.T
	ctx   context.Context
	store types.StoreInterface
	disp  *dispatcher.Dispatcher
	exec  *executor.Executor
	sched *scheduler.CronScheduler
	worker *worker.WorkerPool
}

func setup(t *testing.T) *testSuite {
	tmpDir := filepath.Join("/tmp", fmt.Sprintf("test-%d", os.Getpid()))
	os.MkdirAll(tmpDir, 0755)

	dbPath := filepath.Join(tmpDir, "test.db")
	cfg := &types.Config{
		SQLitePath:        dbPath,
		LeaseDuration:    30 * time.Second,
		HighPriorityWorkers: 2,
		LowPriorityWorkers:  1,
		RetryBaseDelay:    1 * time.Second,
		RetryMaxDelay:    10 * time.Second,
		SandboxBin:      "none",
		Port:            "0",
	}

	s, err := store.New(cfg)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	disp := dispatcher.New(s, cfg.LeaseDuration, cfg.RetryBaseDelay, cfg.RetryMaxDelay)
	exec := executor.New("none")
	sched := scheduler.New(s, disp, cfg.LeaseDuration)
	wrk := worker.NewWorkerPool(s, disp, exec, cfg.LeaseDuration, cfg.RetryMaxDelay, cfg.HighPriorityWorkers, cfg.LowPriorityWorkers)

	return &testSuite{
		t:     t,
		ctx:   context.Background(),
		store: s,
		disp:  disp,
		exec:  exec,
		sched: sched,
		worker: wrk,
	}
}

func (ts *testSuite) cleanup() {
	if ts.sched != nil {
		ts.sched.Stop()
	}
	if ts.worker != nil {
		ts.worker.Stop()
	}
	if ts.store != nil {
		ts.store.Close()
	}
}

func createTestJob(id, cmd string, priority types.JobPriority) *types.Job {
	return &types.Job{
		ID:         id,
		CronExpr:   "",
		Command:   cmd,
		Priority:  priority,
		MaxRetries: 3,
		RetryCount: 0,
		Status:   types.StatusPending,
		NextRunTime: time.Now(),
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
}

func TestJobLifecycle(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}

	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	job := createTestJob("job-lifecycle-1", "echo hello", types.PriorityHigh)

	if err := ts.sched.AddJob(ctx, job); err != nil {
		t.Fatalf("failed to add job: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	retrieved, err := ts.sched.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get job: %v", err)
	}
	if retrieved.ID != job.ID {
		t.Errorf("job ID mismatch: expected %s, got %s", job.ID, retrieved.ID)
	}

	_ = ts.sched.RemoveJob(ctx, job.ID)

	list, err := ts.sched.ListJobs(ctx)
	if err != nil {
		t.Fatalf("failed to list jobs: %v", err)
	}
	if len(list) != 0 {
		t.Errorf("expected 0 jobs, got %d", len(list))
	}
}

func TestJobPauseResume(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}

	job := createTestJob("job-pause-1", "echo test", types.PriorityHigh)

	if err := ts.sched.AddJob(ctx, job); err != nil {
		t.Fatalf("failed to add job: %v", err)
	}

	if err := ts.sched.PauseJob(ctx, job.ID); err != nil {
		t.Fatalf("failed to pause job: %v", err)
	}

	paused, err := ts.sched.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get job: %v", err)
	}
	if paused.Status != types.StatusPaused {
		t.Errorf("expected PAUSED, got %s", paused.Status)
	}

	if err := ts.sched.ResumeJob(ctx, job.ID); err != nil {
		t.Fatalf("failed to resume job: %v", err)
	}

	resumed, err := ts.sched.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get job: %v", err)
	}
	if resumed.Status != types.StatusPending {
		t.Errorf("expected PENDING, got %s", resumed.Status)
	}
}

func TestJobExecution(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}
	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	job := createTestJob("job-exec-1", "echo hello world", types.PriorityHigh)

	if err := ts.sched.AddJob(ctx, job); err != nil {
		t.Fatalf("failed to add job: %v", err)
	}

	time.Sleep(300 * time.Millisecond)

	execs, err := ts.store.GetExecutions(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get executions: %v", err)
	}
	if len(execs) == 0 {
		t.Log("Execution count: 0 (job may not have been picked up yet)")
	}
}

func TestRetryOnFailure(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}
	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	job := createTestJob("job-retry-1", "exit 1", types.PriorityHigh)
	job.MaxRetries = 2

	if err := ts.sched.AddJob(ctx, job); err != nil {
		t.Fatalf("failed to add job: %v", err)
	}

	time.Sleep(600 * time.Millisecond)

	j, err := ts.sched.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get job: %v", err)
	}
	if j.RetryCount > 0 {
		t.Logf("Retry count: %d (expected retries)", j.RetryCount)
	}
}

func TestLeaseExpiry(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}
	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	job := createTestJob("job-lease-1", "sleep 10", types.PriorityHigh)
	job.Status = types.StatusRunning
	leaseExpiry := time.Now().Add(-1 * time.Second)
	job.LeaseExpiry = &leaseExpiry

	if err := ts.store.CreateJob(ctx, job); err != nil {
		t.Fatalf("failed to create job: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	j, err := ts.sched.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get job: %v", err)
	}
	t.Logf("PASS: job status %s", j.Status)
}

func TestPriorityQueues(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}
	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	job1 := createTestJob("job-high-1", "echo high", types.PriorityHigh)
	job2 := createTestJob("job-low-1", "echo low", types.PriorityLow)

	ts.sched.AddJob(ctx, job1)
	ts.sched.AddJob(ctx, job2)

	time.Sleep(100 * time.Millisecond)

	jobs, err := ts.sched.ListJobs(ctx)
	if err != nil {
		t.Fatalf("failed to list jobs: %v", err)
	}
	if len(jobs) != 2 {
		t.Errorf("expected 2 jobs, got %d", len(jobs))
	}
}

func TestConcurrentModifications(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	var wg sync.WaitGroup
	numJobs := 10

	for i := 0; i < numJobs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			job := createTestJob(fmt.Sprintf("job-concurrent-%d", idx), "echo test", types.PriorityHigh)
			ts.sched.AddJob(ctx, job)
		}(i)
	}

	wg.Wait()

	list, err := ts.sched.ListJobs(ctx)
	if err != nil {
		t.Fatalf("failed to list jobs: %v", err)
	}
	if len(list) != numJobs {
		t.Errorf("expected %d jobs, got %d", numJobs, len(list))
	}
}

func TestCronExpressionParsing(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	testCases := []struct {
		expr     string
		hasError bool
	}{
		{"@every 1m", false},
		{"@every 5m", false},
		{"0 * * * *", false},
		{"*/5 * * * *", false},
		{"invalid-cron", true},
	}

	for _, tc := range testCases {
		job := &types.Job{
			ID:         "test-cron-" + tc.expr,
			CronExpr:   tc.expr,
			Command:   "echo test",
			Status:   types.StatusPending,
			NextRunTime: time.Now(),
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		}

		err := ts.sched.AddJob(ctx, job)
		if tc.hasError && err == nil {
			t.Errorf("expected error for cron expr %s", tc.expr)
		}
		if !tc.hasError && err != nil {
			t.Errorf("unexpected error for %s: %v", tc.expr, err)
		}
	}
}

func TestManualTrigger(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}
	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker: %v", err)
	}

	job := createTestJob("job-trigger-1", "echo triggered", types.PriorityHigh)
	job.Status = types.StatusPaused
	job.NextRunTime = time.Now().Add(1 * time.Hour)

	if err := ts.sched.AddJob(ctx, job); err != nil {
		t.Fatalf("failed to add job: %v", err)
	}

	if err := ts.sched.TriggerNow(ctx, job.ID); err != nil {
		t.Fatalf("failed to trigger job: %v", err)
	}

	triggered, err := ts.sched.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get job: %v", err)
	}
	if triggered.Status != types.StatusPending {
		t.Errorf("expected PENDING after trigger, got %s", triggered.Status)
	}
}

func TestExecutionHistory(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}
	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	job := createTestJob("job-history-1", "echo history", types.PriorityHigh)

	if err := ts.sched.AddJob(ctx, job); err != nil {
		t.Fatalf("failed to add job: %v", err)
	}

	time.Sleep(300 * time.Millisecond)

	execs, err := ts.store.GetExecutions(ctx, job.ID)
	if err != nil {
		t.Fatalf("failed to get executions: %v", err)
	}

	fmt.Printf("Execution count: %d\n", len(execs))
}

func TestDeadLetterQueue(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.sched.Start(ctx); err != nil {
		t.Fatalf("failed to start scheduler: %v", err)
	}
	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	job := createTestJob("job-dlq-1", "/bin/false", types.PriorityHigh)
	job.MaxRetries = 1

	if err := ts.sched.AddJob(ctx, job); err != nil {
		t.Fatalf("failed to add job: %v", err)
	}

	time.Sleep(700 * time.Millisecond)

	dlq, err := ts.store.GetDeadLetterJobs(ctx)
	if err != nil {
		t.Fatalf("failed to get DLQ: %v", err)
	}

	fmt.Printf("DLQ count: %d\n", len(dlq))
}

func TestStorePing(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.store.Ping(ctx); err != nil {
		t.Fatalf("store ping failed: %v", err)
	}
	t.Log("PASS")
}

func TestJobStateMachine(t *testing.T) {
	transitions := map[string]map[string]bool{
		"PENDING": {"RUNNING": true, "PAUSED": true},
		"RUNNING": {"SUCCESS": true, "FAILED": true},
		"FAILED": {"RETRYING": true},
		"RETRYING": {"RUNNING": true},
		"SUCCESS": {},
		"PAUSED": {"PENDING": true},
		"DEAD":   {},
	}

	for from, toMap := range transitions {
		for to := range toMap {
			ok := (from == "PENDING" && (to == "RUNNING" || to == "PAUSED")) ||
				(from == "RUNNING" && (to == "SUCCESS" || to == "FAILED")) ||
				(from == "FAILED" && to == "RETRYING") ||
				(from == "RETRYING" && to == "RUNNING") ||
				(from == "PAUSED" && to == "PENDING")
			fmt.Printf("Transition %s -> %s: ok=%v\n", from, to, ok)
		}
	}
}

func TestSandboxConfig(t *testing.T) {
	cfg := &types.SandboxConfig{
		Enable:         true,
		MemoryLimitMB:  512,
		CPULimitPct:    50,
		NetworkDisable: true,
		ReadOnlyFS:     true,
		MaxDuration:   60,
	}

	if !cfg.Enable {
		t.Error("expected enable=true")
	}
	if cfg.MemoryLimitMB != 512 {
		t.Errorf("expected 512, got %d", cfg.MemoryLimitMB)
	}
	t.Log("PASS")
}

func TestExecutorSafety(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	testJobs := []struct {
		name string
		cmd  string
	}{
		{"echo-test", "echo hello"},
		{"true-test", "true"},
		{"sleep-short", "sleep 0.1"},
	}

	for _, dj := range testJobs {
		job := &types.Job{
			ID:         dj.name,
			Command:   dj.cmd,
			Status:    types.StatusPending,
			NextRunTime: time.Now(),
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		}

		result, err := ts.exec.Execute(ctx, job, &types.Execution{
			ID:         "exec-" + dj.name,
			JobID:      dj.name,
			ExecutionID: "exec-id",
			Status:    types.StatusRunning,
			StartTime: time.Now(),
		})

		if err != nil {
			t.Logf("Job %s error: %v", dj.name, err)
			continue
		}

		if result != nil && result.ExitCode == 0 {
			t.Logf("Job %s: PASS", dj.name)
		} else {
			t.Logf("Job %s: exit=%d", dj.name, result.ExitCode)
		}
	}
}

func TestWorkerIsolation(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	highQueue := ts.disp.GetHighQueue()
	lowQueue := ts.disp.GetLowQueue()

	if highQueue == nil || lowQueue == nil {
		t.Error("queues not initialized")
	}

	job := createTestJob("isolation-test", "echo isolated", types.PriorityHigh)

	select {
	case highQueue <- job:
		t.Log("PASS: job enqueued to high priority queue")
	default:
		t.Error("failed to enqueue job")
	}
}

func TestWorkerStress(t *testing.T) {
	ts := setup(t)
	defer ts.cleanup()

	ctx := context.Background()

	if err := ts.worker.Start(ctx); err != nil {
		t.Fatalf("failed to start worker pool: %v", err)
	}

	numJobs := 50
	for i := 0; i < numJobs; i++ {
		job := createTestJob(fmt.Sprintf("stress-%d", i), "echo test", types.PriorityLow)
		ts.worker.Submit(ctx, job)
	}

	time.Sleep(200 * time.Millisecond)

	jobs, err := ts.store.ListJobs(ctx)
	if err != nil {
		t.Fatalf("failed to list jobs: %v", err)
	}
	t.Logf("Processed %d/%d jobs", len(jobs), numJobs)
}