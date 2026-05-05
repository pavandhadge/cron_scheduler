# Cron Scheduler Architecture

## System Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        Scheduler System                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  ┌──────────────┐         ┌──────────────┐         ┌──────────────┐    │
│  │   HTTP API   │────────▶│  Scheduler  │────────▶│ Dispatcher  │    │
│  │  (Commands)  │         │ (robfig/   │         │  (Queue     │    │
│  │              │◀────────│   cron/v3) │         │  Manager)   │    │
│  └──────────────┘         └──────────────┘         └──────────────┘    │
│                                    │                     │              │
│                                    ▼                     ▼              │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                      SQLite Persistence                           │  │
│  │  - Jobs table                                                      │  │
│  │  - Executions table                                                │  │
│  │  - Dead letter queue                                              │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                       │
│                         Worker Queues                                  │
│  ┌───────────────────┐     ┌───────────────────┐                       │
│  │  High Priority    │     │  Low Priority     │                       │
│  │  Queue (2 workers)│     │  Queue (1 worker) │                       │
│  │  ─────────────── │     │  ──────────────   │                       │
│  │  • Immediate     │     │  • Delayed        │                       │
│  │  • Real-time     │     │  • Batch          │                       │
│  └───────────────────┘     └───────────────────┘                       │
│           │                           │                                 │
│           ▼                           ▼                                 │
│  ┌───────────────────┐     ┌───────────────────┐                       │
│  │  Worker 1         │     │  Worker 3         │                       │
│  │  Worker 2         │     │  (delayed)        │                       │
│  └───────────────────┘     └───────────────────┘                       │
│           │                           │                                 │
│           └───────────┬─────────────┘                                 │
│                       ▼                                                │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                Execution Engine                                   │  │
│  │  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐              │  │
│  │  │   nsjail    │ or│   firejail   │ or│   fallback  │              │  │
│  │  │ (preferred) │   │  (fallback)  │   │ (no sandbox)│              │  │
│  │  └─────────────┘   └─────────────┘   └─────────────┘              │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                       │
└─────────────────────────────────────────────────────────────────────┘
```

## Data Flow

1. **Job Creation**: HTTP API → SQLite → In-memory job registry
2. **Scheduling**: robfig/cron evaluates cron expressions → triggers at scheduled times
3. **Dispatch**: Scheduler notifies dispatcher → job placed in appropriate queue
4. **Execution**: Worker picks job → acquires lease → executes in sandbox → records result
5. **Retry/Failure**: Failed jobs → retry queue with exponential backoff → dead letter after max retries

## Component Responsibilities

### 1. Scheduler (scheduler.go)
- Evaluates cron expressions using robfig/cron/v3
- Triggers jobs at their scheduled times
- Does NOT execute jobs - only notifies dispatcher
- Uses in-memory cron parser for efficiency
- Persists next_run_time to SQLite

### 2. Dispatcher (dispatcher.go)
- Manages job queuing
- Routes jobs to appropriate priority queue
- Handles lease mechanism
- Coordinates with workers

### 3. Worker Pool (worker.go)
- Goroutine-based workers (not processes)
- High priority: 2 workers for real-time jobs
- Low priority: 1 worker for delayed execution
- Blocking select for efficiency
- Lease renewal before expiry

### 4. Execution Engine (executor.go)
- Subprocess execution
- Sandboxing via nsjail/firejail/fallback
- Resource limits (CPU, memory)
- Filesystem restrictions
- Optional network disable
- Syscall filtering

### 5. Persistence (store.go)
- SQLite with modernc.org/sqlite
- Jobs table with full state machine
- Execution history
- Dead letter queue

### 6. Retry System (retry.go)
- Exponential backoff calculator
- Separate retry queue
- Dead letter detection
- Configurable max retries

## Job States

```
PENDING ──▶ RUNNING ──▶ SUCCESS
   │         │
   │         │
   │         └──────▶ FAILED ──▶ RETRYING ──▶ RUNNING
   │                               │
   │                               └──────────▶ DEAD (DLQ)
   │
   └─────────────────────────────▶ PAUSED
```

## Lease Mechanism

```
Worker starts job:
  1. UPDATE jobs SET status='RUNNING', lease_expiry=NOW()+lease_duration
  2. Begin execution

Before lease expiry:
  1. UPDATE jobs SET lease_expiry=NOW()+lease_duration (heartbeat)
  2. Continue execution

If lease expires (worker crashed):
  1. SELECT status WHERE lease_expiry < NOW()
  2. UPDATE jobs SET status='FAILED', next_run_time=next_retry_time
  3. Job becomes eligible for retry
```

## Memory Profile

- Scheduler: ~5 MB (cron parser + job registry)
- Workers (3): ~10 MB each = 30 MB
- Execution engine: ~5 MB
- SQLite + buffers: ~5 MB
- **Total: ~50 MB**

## Interface Design (for future distributed scaling)

```go
// QueueInterface - abstracts queue implementation
type QueueInterface interface {
    Enqueue(ctx context.Context, job *Job) error
    Dequeue(ctx context.Context) (*Job, error)
    Lease(ctx context.Context, duration time.Duration) error
    Release(ctx context.Context) error
}

// StoreInterface - abstracts persistence
type StoreInterface interface {
    CreateJob(ctx context.Context, job *Job) error
    GetJob(ctx context.Context, id string) (*Job, error)
    UpdateJob(ctx context.Context, job *Job) error
    ListJobs(ctx context.Context) ([]*Job, error)
    AddExecution(ctx context.Context, exec *Execution) error
}

// ExecutorInterface - abstracts execution
type ExecutorInterface interface {
    Execute(ctx context.Context, job *Job) (*ExecutionResult, error)
}
```

## Trade-offs

| Aspect | Decision | Rationale |
|--------|----------|-----------|
| Scheduler | In-memory cron | Eliminates DB polling, instant triggers |
| Workers | Goroutines not processes | Lower memory, easier coordination |
| Queues | Go channels | Native blocking, no busy polling |
| Sandbox | nsjail preferred | Best security, fallback to firejail |
| Persistence | SQLite | Single file, ACID, low memory |
| Lease duration | Configurable | Balances crash detection vs overhead |
| Retry backoff | Exponential | Prevents thundering herd |

## Future Distributed Design

1. **Queue replacement**: Implement QueueInterface with Redis
2. **Leader election**: Add lease-based leader election
3. **Worker distribution**: Workers can run on different nodes
4. **Result storage**: Execution results to distributed store