package scheduler

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/pavandhadge/ai_brain/internal/types"
)

type CronScheduler struct {
	cron          *cron.Cron
	store         types.StoreInterface
	dispatcher    types.DispatcherInterface
	leaseDuration time.Duration
	jobs          sync.Map
	mu            sync.RWMutex
	stop          chan struct{}
	wg            sync.WaitGroup
	jobCreateMu    sync.Mutex
}

func New(store types.StoreInterface, dispatcher types.DispatcherInterface, leaseDuration time.Duration) *CronScheduler {
	s := &CronScheduler{
		cron:         cron.New(cron.WithSeconds()),
		store:        store,
		dispatcher:   dispatcher,
		leaseDuration: leaseDuration,
		stop:         make(chan struct{}),
	}

	s.cron.AddFunc("@every 1m", func() {
		if err := s.checkDueJobs(context.Background()); err != nil {
			fmt.Printf("check due jobs error: %v\n", err)
		}
	})

	s.cron.AddFunc("@every 30s", func() {
		if err := s.checkExpiredLeases(context.Background()); err != nil {
			fmt.Printf("check expired leases error: %v\n", err)
		}
	})

	return s
}

func (s *CronScheduler) Start(ctx context.Context) error {
	jobs, err := s.store.ListJobs(ctx)
	if err != nil {
		return fmt.Errorf("listing jobs: %w", err)
	}

	for _, job := range jobs {
		if job.Status == types.StatusPending || job.Status == types.StatusRetrying {
			if err := s.scheduleJob(job); err != nil {
				fmt.Printf("scheduling job %s: %v\n", job.ID, err)
			}
		}
	}

	s.cron.Start()
	return nil
}

func (s *CronScheduler) Stop() {
	close(s.stop)
	s.cron.Stop()
	s.wg.Wait()
}

func (s *CronScheduler) scheduleJob(job *types.Job) error {
	if job.Status == types.StatusPaused || job.Status == types.StatusDead {
		return nil
	}

	nextTime := s.calculateNextRun(job)
	if nextJob, err := s.store.GetJob(context.Background(), job.ID); err == nil {
		nextJob.NextRunTime = nextTime
		_ = s.store.UpdateJob(context.Background(), nextJob)
	}

	if job.CronExpr == "" {
		return nil
	}

	s.jobs.Store(job.ID, job)

	return nil
}

func (s *CronScheduler) calculateNextRun(job *types.Job) time.Time {
	if job.CronExpr == "" {
		now := time.Now()
		return now.Add(s.leaseDuration)
	}

	parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	if _, err := parser.Parse(job.CronExpr); err != nil {
		now := time.Now()
		return now.Add(s.leaseDuration)
	}

	schedule, err := parser.Parse(job.CronExpr)
	if err != nil {
		now := time.Now()
		return now.Add(s.leaseDuration)
	}

	return schedule.Next(time.Now())
}

func (s *CronScheduler) AddJob(ctx context.Context, job *types.Job) error {
	s.jobCreateMu.Lock()
	defer s.jobCreateMu.Unlock()
	
	if job.CronExpr != "" {
		spec := cron.New()
		_, err := spec.AddFunc(job.CronExpr, func() {})
		if err != nil {
			return fmt.Errorf("invalid cron expression: %w", err)
		}
	}
	job.NextRunTime = s.calculateNextRun(job)

	if err := s.store.CreateJob(ctx, job); err != nil {
		return fmt.Errorf("creating job: %w", err)
	}

	if job.Status == types.StatusPending || job.Status == types.StatusRetrying {
		return s.scheduleJob(job)
	}

	return nil
}

func (s *CronScheduler) RemoveJob(ctx context.Context, jobID string) error {
	s.jobs.Delete(jobID)
	return s.store.DeleteJob(ctx, jobID)
}

func (s *CronScheduler) PauseJob(ctx context.Context, jobID string) error {
	job, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return err
	}

	job.Status = types.StatusPaused
	job.UpdatedAt = time.Now()
	s.jobs.Delete(jobID)

	return s.store.UpdateJob(ctx, job)
}

func (s *CronScheduler) ResumeJob(ctx context.Context, jobID string) error {
	job, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return err
	}

	job.Status = types.StatusPending
	job.NextRunTime = s.calculateNextRun(job)
	job.UpdatedAt = time.Now()

	if err := s.store.UpdateJob(ctx, job); err != nil {
		return err
	}

	return s.scheduleJob(job)
}

func (s *CronScheduler) checkDueJobs(ctx context.Context) error {
	jobs, err := s.store.GetDueJobs(ctx)
	if err != nil {
		return fmt.Errorf("getting due jobs: %w", err)
	}

	for _, job := range jobs {
		s.wg.Add(1)
		go func(j *types.Job) {
			defer s.wg.Done()
			if err := s.dispatcher.Dispatch(context.Background(), j); err != nil {
				fmt.Printf("dispatching job %s: %v\n", j.ID, err)
			}
		}(job)
	}

	return nil
}

func (s *CronScheduler) checkExpiredLeases(ctx context.Context) error {
	jobs, err := s.store.GetExpiredLeaseJobs(ctx)
	if err != nil {
		return fmt.Errorf("getting expired lease jobs: %w", err)
	}

	for _, job := range jobs {
		job.Status = types.StatusFailed
		job.RetryCount++
		job.UpdatedAt = time.Now()

		if job.RetryCount >= job.MaxRetries {
			job.Status = types.StatusDead
		} else {
			job.Status = types.StatusRetrying
			delay := s.calculateRetryDelay(job.RetryCount)
			job.NextRunTime = time.Now().Add(delay)
		}

		if err := s.store.UpdateJob(ctx, job); err != nil {
			fmt.Printf("updating expired lease job %s: %v\n", job.ID, err)
			continue
		}

		fmt.Printf("job %s lease expired, retry count: %d\n", job.ID, job.RetryCount)
	}

	return nil
}

func (s *CronScheduler) calculateRetryDelay(retryCount int) time.Duration {
	base := 5 * time.Second
	max := 1 * time.Hour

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

func (s *CronScheduler) RenewLease(ctx context.Context, jobID string) error {
	job, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return err
	}

	expiry := time.Now().Add(s.leaseDuration)
	job.LeaseExpiry = &expiry
	job.UpdatedAt = time.Now()

	return s.store.UpdateJob(ctx, job)
}

func (s *CronScheduler) GetJob(ctx context.Context, jobID string) (*types.Job, error) {
	return s.store.GetJob(ctx, jobID)
}

func (s *CronScheduler) ListJobs(ctx context.Context) ([]*types.Job, error) {
	return s.store.ListJobs(ctx)
}

func (s *CronScheduler) TriggerNow(ctx context.Context, jobID string) error {
	job, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return err
	}

	job.Status = types.StatusPending
	job.NextRunTime = time.Now()
	job.UpdatedAt = time.Now()

	if err := s.store.UpdateJob(ctx, job); err != nil {
		return err
	}

	return nil
}