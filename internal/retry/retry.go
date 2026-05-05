package retry

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/pavandhadge/ai_brain/internal/types"
)

type RetryManager struct {
	store         types.StoreInterface
	dispatcher    types.DispatcherInterface
	baseDelay     time.Duration
	maxDelay     time.Duration
	retryJobs     map[string]*time.Timer
	mu           sync.Mutex
	stop         chan struct{}
}

func NewRetryManager(
	store types.StoreInterface,
	dispatcher types.DispatcherInterface,
	baseDelay time.Duration,
	maxDelay time.Duration,
) *RetryManager {
	return &RetryManager{
		store:      store,
		dispatcher: dispatcher,
		baseDelay: baseDelay,
		maxDelay:  maxDelay,
		retryJobs:  make(map[string]*time.Timer),
		stop:      make(chan struct{}),
	}
}

func (rm *RetryManager) Start(ctx context.Context) error {
	go rm.processDeadLetterQueue(ctx)
	return nil
}

func (rm *RetryManager) Stop() {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	for _, timer := range rm.retryJobs {
		timer.Stop()
	}
	close(rm.stop)
}

func (rm *RetryManager) ScheduleRetry(ctx context.Context, job *types.Job) error {
	delay := rm.calculateDelay(job.RetryCount)

	rm.mu.Lock()
	defer rm.mu.Unlock()

	if job.LeaseExpiry != nil {
		delete(rm.retryJobs, job.ID)
	}

	timer := time.AfterFunc(delay, func() {
		if err := rm.dispatchRetry(ctx, job); err != nil {
			fmt.Printf("retry: failed to dispatch job %s: %v\n", job.ID, err)
		}
	})

	rm.retryJobs[job.ID] = timer
	job.NextRunTime = time.Now().Add(delay)
	job.Status = types.StatusRetrying
	job.UpdatedAt = time.Now()

	return rm.store.UpdateJob(ctx, job)
}

func (rm *RetryManager) CancelRetry(jobID string) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	if timer, ok := rm.retryJobs[jobID]; ok {
		timer.Stop()
		delete(rm.retryJobs, jobID)
	}
}

func (rm *RetryManager) calculateDelay(retryCount int) time.Duration {
	delay := rm.baseDelay
	for i := 0; i < retryCount && i < 10; i++ {
		delay *= 2
		if delay > rm.maxDelay {
			delay = rm.maxDelay
			break
		}
	}
	return delay
}

func (rm *RetryManager) dispatchRetry(ctx context.Context, job *types.Job) error {
	rm.mu.Lock()
	delete(rm.retryJobs, job.ID)
	rm.mu.Unlock()

	return rm.dispatcher.Dispatch(ctx, job)
}

func (rm *RetryManager) processDeadLetterQueue(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			rm.processDLQ(ctx)
		case <-rm.stop:
			return
		}
	}
}

func (rm *RetryManager) processDLQ(ctx context.Context) {
	jobs, err := rm.store.GetDeadLetterJobs(ctx)
	if err != nil {
		fmt.Printf("retry: failed to get dead letter jobs: %v\n", err)
		return
	}

	for _, job := range jobs {
		fmt.Printf("retry: dead letter job %s (retries: %d/%d)\n", job.ID, job.RetryCount, job.MaxRetries)
	}
}