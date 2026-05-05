package dispatcher

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/pavandhadge/ai_brain/internal/types"
)

type Dispatcher struct {
	store      types.StoreInterface
	highQueue  chan *types.Job
	lowQueue   chan *types.Job
	leaseDuration time.Duration
	retryBaseDelay  time.Duration
	retryMaxDelay   time.Duration
	wg         sync.WaitGroup
	stop       chan struct{}
}

func New(
	store types.StoreInterface,
	leaseDuration time.Duration,
	retryBaseDelay time.Duration,
	retryMaxDelay time.Duration,
) *Dispatcher {
	return &Dispatcher{
		store:           store,
		highQueue:       make(chan *types.Job, 100),
		lowQueue:        make(chan *types.Job, 100),
		leaseDuration:   leaseDuration,
		retryBaseDelay:  retryBaseDelay,
		retryMaxDelay:   retryMaxDelay,
		stop:            make(chan struct{}),
	}
}

func (d *Dispatcher) Start(ctx context.Context) error {
	return nil
}

func (d *Dispatcher) Stop() {
	close(d.stop)
	d.wg.Wait()
}

func (d *Dispatcher) Dispatch(ctx context.Context, job *types.Job) error {
	job.Status = types.StatusRunning
	now := time.Now()
	job.LastRunTime = &now
	expiry := now.Add(d.leaseDuration)
	job.LeaseExpiry = &expiry
	job.UpdatedAt = now

	if err := d.store.UpdateJob(ctx, job); err != nil {
		return fmt.Errorf("updating job status: %w", err)
	}

	return d.EnqueueHighPriority(ctx, job)
}

func (d *Dispatcher) EnqueueHighPriority(ctx context.Context, job *types.Job) error {
	select {
	case d.highQueue <- job:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return fmt.Errorf("high priority queue full")
	}
}

func (d *Dispatcher) EnqueueLowPriority(ctx context.Context, job *types.Job) error {
	select {
	case d.lowQueue <- job:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return fmt.Errorf("low priority queue full")
	}
}

func (d *Dispatcher) EnqueueRetry(ctx context.Context, job *types.Job, delay time.Duration) error {
	job.Status = types.StatusRetrying
	job.NextRunTime = time.Now().Add(delay)
	job.UpdatedAt = time.Now()

	if err := d.store.UpdateJob(ctx, job); err != nil {
		return fmt.Errorf("updating retry job: %w", err)
	}

	go func() {
		select {
		case d.lowQueue <- job:
		case <-time.After(delay):
			d.EnqueueLowPriority(context.Background(), job)
		}
	}()

	return nil
}

func (d *Dispatcher) DequeueHighPriority(ctx context.Context) (*types.Job, error) {
	select {
	case job := <-d.highQueue:
		return job, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (d *Dispatcher) DequeueLowPriority(ctx context.Context) (*types.Job, error) {
	select {
	case job := <-d.lowQueue:
		return job, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (d *Dispatcher) QueueLen() (high, low int) {
	return len(d.highQueue), len(d.lowQueue)
}

func (d *Dispatcher) GetHighQueue() chan *types.Job {
	return d.highQueue
}

func (d *Dispatcher) GetLowQueue() chan *types.Job {
	return d.lowQueue
}