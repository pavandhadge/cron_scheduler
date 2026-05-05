package worker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/pavandhadge/ai_brain/internal/types"
)

type Worker struct {
	id            int
	priority     types.JobPriority
	queue        <-chan *types.Job
	store        types.StoreInterface
	executor     types.ExecutorInterface
	dispatcher   types.DispatcherInterface
	leaseDuration time.Duration
	retryMaxDelay time.Duration
	stop        chan struct{}
	wg          sync.WaitGroup
}

type WorkerPool struct {
	store         types.StoreInterface
	dispatcher   types.DispatcherInterface
	executor     types.ExecutorInterface
	leaseDuration time.Duration
	retryMaxDelay time.Duration
	highWorkers  int
	lowWorkers   int
	workers     []*Worker
	wg          sync.WaitGroup
	stop        chan struct{}
	workerID    string
}

func NewWorkerWithConfig(
	store types.StoreInterface,
	dispatcher types.DispatcherInterface,
	executor types.ExecutorInterface,
	leaseDuration time.Duration,
	retryMaxDelay time.Duration,
	priority types.JobPriority,
	workerCount int,
) *WorkerPool {
	return &WorkerPool{
		store:         store,
		dispatcher:   dispatcher,
		executor:     executor,
		leaseDuration: leaseDuration,
		retryMaxDelay: retryMaxDelay,
		highWorkers:   workerCount,
		lowWorkers:   0,
		stop:        make(chan struct{}),
		workerID:    "",
	}
}

func (wp *WorkerPool) SetWorkerID(id string) {
	wp.workerID = id
}

func NewWorkerPool(
	store types.StoreInterface,
	dispatcher types.DispatcherInterface,
	executor types.ExecutorInterface,
	leaseDuration time.Duration,
	retryMaxDelay time.Duration,
	highWorkers int,
	lowWorkers int,
) *WorkerPool {
	return &WorkerPool{
		store:         store,
		dispatcher:   dispatcher,
		executor:     executor,
		leaseDuration: leaseDuration,
		retryMaxDelay: retryMaxDelay,
		highWorkers:   highWorkers,
		lowWorkers:   lowWorkers,
		stop:        make(chan struct{}),
	}
}

func (wp *WorkerPool) getQueues() (high, low chan *types.Job) {
	return wp.dispatcher.GetHighQueue(), wp.dispatcher.GetLowQueue()
}

func (wp *WorkerPool) Start(ctx context.Context) error {
	highQueue, lowQueue := wp.getQueues()

	for i := 0; i < wp.highWorkers; i++ {
		w := newWorker(i, types.PriorityHigh, highQueue, wp.store, wp.executor, wp.dispatcher, wp.leaseDuration, wp.retryMaxDelay)
		wp.workers = append(wp.workers, w)
		go w.run(ctx)
	}

	for i := 0; i < wp.lowWorkers; i++ {
		w := newWorker(wp.highWorkers+i, types.PriorityLow, lowQueue, wp.store, wp.executor, wp.dispatcher, wp.leaseDuration, wp.retryMaxDelay)
		wp.workers = append(wp.workers, w)
		go w.run(ctx)
	}

	return nil
}

func (wp *WorkerPool) Stop() {
	close(wp.stop)
	for _, w := range wp.workers {
		close(w.stop)
	}
	wp.wg.Wait()
}

func (wp *WorkerPool) Submit(ctx context.Context, job *types.Job) error {
	if job.Priority == types.PriorityHigh {
		return wp.dispatcher.EnqueueHighPriority(ctx, job)
	}
	return wp.dispatcher.EnqueueLowPriority(ctx, job)
}

func (wp *WorkerPool) EnqueueRetry(ctx context.Context, job *types.Job, delay time.Duration) error {
	backoff := wp.calculateRetryDelay(job.RetryCount)
	job.NextRunTime = time.Now().Add(backoff)
	job.Status = types.StatusRetrying
	job.UpdatedAt = time.Now()

	if err := wp.store.UpdateJob(ctx, job); err != nil {
		return fmt.Errorf("updating retry job: %w", err)
	}

	go func() {
		select {
		case <-time.After(backoff):
			wp.dispatcher.EnqueueLowPriority(context.Background(), job)
		}
	}()

	return nil
}

func (wp *WorkerPool) calculateRetryDelay(retryCount int) time.Duration {
	base := 5 * time.Second
	max := wp.retryMaxDelay

	delay := base
	for i := 0; i < retryCount && i < 10; i++ {
		delay *= 2
		if delay > max {
			delay = max
			break
		}
	}

	return delay
}

func newWorker(
	id int,
	priority types.JobPriority,
	queue <-chan *types.Job,
	store types.StoreInterface,
	executor types.ExecutorInterface,
	dispatcher types.DispatcherInterface,
	leaseDuration time.Duration,
	retryMaxDelay time.Duration,
) *Worker {
	return &Worker{
		id:            id,
		priority:     priority,
		queue:        queue,
		store:        store,
		executor:     executor,
		dispatcher:   dispatcher,
		leaseDuration: leaseDuration,
		retryMaxDelay: retryMaxDelay,
		stop:        make(chan struct{}),
	}
}

func (w *Worker) run(ctx context.Context) {
	w.wg.Add(1)
	defer w.wg.Done()

	ticker := time.NewTicker(w.leaseDuration / 3)
	defer ticker.Stop()

	for {
		select {
		case job := <-w.queue:
			w.processJob(ctx, job)
		case <-ticker.C:
			w.checkLease(ctx)
		case <-w.stop:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (w *Worker) processJob(ctx context.Context, job *types.Job) {
	exec := &types.Execution{
		ID:            uuid.New().String(),
		JobID:         job.ID,
		ExecutionID:  uuid.New().String(),
		Status:       types.StatusRunning,
		StartTime:    time.Now(),
		RetryAttempt: job.RetryCount,
	}

	if err := w.store.AddExecution(ctx, exec); err != nil {
		fmt.Printf("worker %d: failed to add execution for job %s: %v\n", w.id, job.ID, err)
		job.Status = types.StatusFailed
		w.store.UpdateJob(ctx, job)
		return
	}

	result, err := w.executor.Execute(ctx, job, exec)
	if err != nil {
		fmt.Printf("worker %d: execution error for job %s: %v\n", w.id, job.ID, err)
	}

	endTime := time.Now()
	exec.EndTime = &endTime
	exec.ExitCode = result.ExitCode
	exec.Output = result.Output
	exec.Error = result.Error

	if result.ExitCode == 0 {
		exec.Status = types.StatusSuccess
		job.Status = types.StatusSuccess
		job.RetryCount = 0
	} else {
		exec.Status = types.StatusFailed
		if w.shouldRetry(job) {
			job.Status = types.StatusRetrying
			job.RetryCount++
			delay := w.calculateRetryDelay(job.RetryCount)
			job.NextRunTime = time.Now().Add(delay)
		} else {
			job.Status = types.StatusDead
		}
	}

	job.UpdatedAt = time.Now()
	job.LastRunTime = &endTime
	job.LeaseExpiry = nil

	if err := w.store.UpdateJob(ctx, job); err != nil {
		fmt.Printf("worker %d: failed to update job %s: %v\n", w.id, job.ID, err)
	}

	w.store.AddExecution(ctx, exec)

	fmt.Printf("worker %d: job %s completed with exit code %d\n", w.id, job.ID, result.ExitCode)
}

func (w *Worker) shouldRetry(job *types.Job) bool {
	return job.RetryCount < job.MaxRetries
}

func (w *Worker) calculateRetryDelay(retryCount int) time.Duration {
	base := 5 * time.Second
	max := w.retryMaxDelay

	delay := base
	for i := 0; i < retryCount && i < 10; i++ {
		delay *= 2
		if delay > max {
			delay = max
			break
		}
	}

	return delay
}

func (w *Worker) checkLease(ctx context.Context) {
	jobs, err := w.store.GetExpiredLeaseJobs(ctx)
	if err != nil {
		return
	}

	for _, job := range jobs {
		job.Status = types.StatusFailed
		job.RetryCount++
		job.UpdatedAt = time.Now()

		if w.shouldRetry(job) {
			job.Status = types.StatusRetrying
			delay := w.calculateRetryDelay(job.RetryCount)
			job.NextRunTime = time.Now().Add(delay)
		} else {
			job.Status = types.StatusDead
		}

		w.store.UpdateJob(ctx, job)
	}
}

func (wp *WorkerPool) QueueLen() (high, low int) {
	high = wp.highWorkers
	low = wp.lowWorkers
	return
}