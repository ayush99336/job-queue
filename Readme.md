Greetings this is readme for my project about Job Queue for learning distrubuted systems which i asked chatgpt to break into steps

# Project: Mini Distributed Job Queue in Rust

## Problem statement

Build a backend service that accepts jobs over HTTP and processes them asynchronously using worker tasks.

A client should be able to:

```text
POST /jobs
```

to submit work like:

```json
{
  "kind": "email",
  "payload": "welcome:user-123"
}
```

The API should respond immediately:

```json
{
  "id": "job-42",
  "status": "queued"
}
```

The actual work must happen **afterward in the background**, without blocking the HTTP request.

Eventually your system should support:

- concurrent workers
- job states
- retries
- timeouts
- delayed jobs
- concurrency limits
- graceful shutdown
- queue metrics
- Redis persistence

The final architecture should roughly become:

```text
                Client
                  │
                  ▼
             Axum API
                  │
                  ▼
             Job Queue
                  │
        ┌─────────┼─────────┐
        ▼         ▼         ▼
     Worker 1  Worker 2  Worker 3
        │         │         │
        └─────────┼─────────┘
                  ▼
             Job Store

Later:

             Redis
         ┌─────┼─────┐
      queued running failed
```

---

# Stage 0 — Define the Job

Your first task is purely modeling.

Create something like:

```rust
struct Job {
    id: u64,
    kind: JobKind,
    payload: String,
    status: JobStatus,
}
```

and enums like:

```rust
enum JobStatus {
    Queued,
    Running,
    Completed,
    Failed,
}
```

### Acceptance criteria

You should be able to construct and print a job.

No Axum yet.

### Learn

- structs
- enums
- ownership
- `derive`
- modeling state explicitly

---

# Stage 1 — Single in-memory queue

Create a Tokio `mpsc` channel.

Your program should:

```text
create job
   ↓
send into queue
   ↓
worker receives it
   ↓
print "processing job..."
```

No HTTP yet.

Example behavior:

```text
queued job 1
worker received job 1
processing...
completed job 1
```

### Acceptance criteria

Send 5 jobs.

One worker processes all 5.

### Learn

- `tokio::sync::mpsc`
- producer / consumer model
- ownership transfer
- async `.send().await`
- `.recv().await`

---

# Stage 2 — Simulate real work

Jobs shouldn't complete instantly.

Create different job types:

```text
Email
ImageResize
ReportGeneration
```

Simulate processing using:

```rust
tokio::time::sleep(...)
```

For example:

```text
Email          → 500ms
ImageResize    → 2s
Report         → 3s
```

### Acceptance criteria

You can visibly see jobs waiting and being processed sequentially.

### Learn

- async waiting
- difference between waiting and blocking
- why `sleep()` is not `std::thread::sleep()`

---

# Stage 3 — Add Axum

Now add:

```text
POST /jobs
```

Request:

```json
{
  "kind": "email",
  "payload": "hello"
}
```

Response:

```json
{
  "id": 1,
  "status": "queued"
}
```

Handler flow:

```text
HTTP request
    ↓
construct Job
    ↓
send to channel
    ↓
return immediately
```

### Acceptance criteria

The HTTP request should return **before the job finishes**.

That distinction is critical.

### Learn

- Axum state
- sharing `mpsc::Sender`
- async request handling
- decoupling request lifecycle from work lifecycle

---

# Stage 4 — Track job status

Add:

```text
GET /jobs/{id}
```

Possible response:

```json
{
  "id": 42,
  "status": "running"
}
```

Store job state in memory.

For now you could use:

```text
HashMap<JobId, Job>
```

behind shared state.

### Acceptance criteria

A job should transition:

```text
QUEUED
  ↓
RUNNING
  ↓
COMPLETED
```

and `/jobs/{id}` should reflect the transition.

### Learn

- `Arc`
- `Mutex` / `RwLock`
- shared mutable state
- state machines
- lock scope

This stage is especially important before your load balancer.

---

# Stage 5 — Multiple workers

One worker is boring.

Run:

```text
Worker 1
Worker 2
Worker 3
Worker 4
```

and allow jobs to be processed concurrently.

You will hit an interesting problem here:

A Tokio `mpsc::Receiver` cannot simply be cloned between workers.

That is intentional.

You now need to think about **how work should be distributed**.

One simple learning implementation is:

```text
Receiver
   ↓
dispatcher
   ↓
spawn job tasks
```

Then later you can model proper worker ownership.

### Acceptance criteria

Submit 10 long-running jobs.

Several should run simultaneously.

### Learn

- `tokio::spawn`
- task ownership
- `Send + 'static`
- concurrency versus parallelism

---

# Stage 6 — Limit concurrency

If you submit 1000 jobs, don't spawn 1000 expensive tasks.

Introduce a:

```rust
tokio::sync::Semaphore
```

For example:

```text
max concurrent jobs = 4
```

System:

```text
100 queued jobs

only:
worker 1 → running
worker 2 → running
worker 3 → running
worker 4 → running

remaining 96 → waiting
```

### Acceptance criteria

Your logs should never show more than N jobs running simultaneously.

### Learn

- semaphores
- backpressure
- bounded concurrency
- resource protection

This concept transfers directly to backend connection limits later.

---

# Stage 7 — Failures

Make some jobs intentionally fail.

For example:

```json
{
  "kind": "email",
  "payload": "fail"
}
```

should fail.

State becomes:

```text
QUEUED
 ↓
RUNNING
 ↓
FAILED
```

Store:

```text
error_message
attempt_count
```

### Acceptance criteria

Failed jobs should not crash the worker.

### Learn

- error propagation
- task failure isolation
- `Result`
- operational failure versus programmer error

---

# Stage 8 — Retry jobs

Add a retry policy:

```text
max_attempts = 3
```

Flow:

```text
attempt 1
   ↓ fail
attempt 2
   ↓ fail
attempt 3
   ↓ success
```

or:

```text
attempt 3
   ↓ fail
permanently FAILED
```

### Acceptance criteria

Retry count is visible via:

```text
GET /jobs/{id}
```

### Learn

- retry policy
- idempotency
- transient vs permanent failures

---

# Stage 9 — Exponential backoff

Don't retry immediately.

Implement something like:

```text
attempt 1 → wait 1s
attempt 2 → wait 2s
attempt 3 → wait 4s
```

### Acceptance criteria

Logs should demonstrate increasing retry intervals.

### Learn

- retry storms
- backoff
- distributed systems resilience

---

# Stage 10 — Job timeout

A worker should not be able to hang forever.

Configure:

```text
job timeout = 5 seconds
```

Use:

```rust
tokio::time::timeout(...)
```

Flow:

```text
job starts
   ↓
takes > 5 sec
   ↓
timeout
   ↓
FAILED / retry
```

### Acceptance criteria

A deliberately slow job gets terminated logically after the configured timeout.

### Learn

- cancellation
- timeout boundaries
- latency budgets

---

# Stage 11 — Delayed jobs

Support:

```json
{
  "kind": "email",
  "payload": "hello",
  "delay_seconds": 10
}
```

It should stay in:

```text
SCHEDULED
```

before becoming:

```text
QUEUED
```

### Acceptance criteria

Job does not execute before its scheduled time.

### Learn

- scheduling
- timers
- background coordination

---

# Stage 12 — Dead-letter queue

If a job exhausts all retries:

```text
queued
 ↓
failed
 ↓
retry
 ↓
failed
 ↓
retry
 ↓
failed
 ↓
DLQ
```

Expose:

```text
GET /jobs/dead
```

### Acceptance criteria

Permanently failed jobs appear separately.

### Learn

- poison messages
- dead-letter queues
- operational debugging

---

# Stage 13 — Graceful shutdown

Press Ctrl+C.

Your application should:

```text
receive SIGINT
    ↓
stop accepting new work
    ↓
finish active jobs
    ↓
shutdown workers
    ↓
exit
```

### Acceptance criteria

Running jobs are not abruptly abandoned.

### Learn

- cancellation tokens
- signal handling
- graceful shutdown
- lifecycle management

This will matter **a lot** in your load balancer.

---

# Stage 14 — Metrics endpoint

Add:

```text
GET /metrics
```

You don't even need Prometheus immediately.

Return:

```json
{
  "queued": 12,
  "running": 4,
  "completed": 1032,
  "failed": 8
}
```

Later make it Prometheus-compatible.

### Learn

- observability
- counters
- gauges
- system state

---

# Stage 15 — Replace memory with Redis

Only now bring in Redis.

Change:

```text
mpsc + HashMap
```

toward:

```text
Redis queue
Redis job state
```

Architecture becomes:

```text
Axum API
   │
   ▼
Redis
   │
   ├── queued
   ├── processing
   ├── scheduled
   └── failed
        │
        ▼
     Workers
```

Now workers can theoretically run as separate processes.

### Acceptance criteria

Restart your Rust application.

Queued jobs should still exist.

### Learn

- persistence
- networked queues
- serialization
- distributed workers

This is the point where that Redis article you found becomes especially relevant.

---

# Stage 16 — Run multiple worker processes

Separate:

```text
API process
```

from:

```text
worker process
```

Then run:

```text
worker A
worker B
worker C
```

all consuming from Redis.

Now you've crossed from:

> async application

into:

> small distributed system

### Learn

- horizontal scaling
- worker coordination
- distributed state

---

# Stage 17 — Bonus: priority queue

Support:

```json
{
  "kind": "email",
  "priority": "high"
}
```

Then:

```text
HIGH
HIGH
MEDIUM
LOW
```

instead of strict FIFO.

Now you can reason about:

- starvation
- fairness
- scheduling algorithms

---

# Recommended repository checkpoints

I'd literally tag releases like this:

```text
v0.1
in-memory queue

v0.2
Axum producer

v0.3
job state tracking

v0.4
concurrent workers

v0.5
semaphore limit

v0.6
retries + backoff

v0.7
timeouts

v0.8
delayed jobs + DLQ

v0.9
graceful shutdown + metrics

v1.0
Redis persistence

v1.1
distributed workers
```

This gives your Git history a meaningful progression instead of:

```text
commit 1: init
commit 2: everything
```

---

# Constraints I'd impose on you

These will force you to learn.

### Until Stage 4

Don't use Redis.

### Until Stage 6

Don't use an existing Rust job-queue framework.

### Throughout the project

Avoid having AI generate entire modules.

When stuck, ask questions like:

> Why can't I clone this receiver?

> Why does `tokio::spawn` require `'static`?

> Should this state use `Mutex` or `RwLock`?

> Am I holding this lock across an `.await`?

Those are the questions that actually teach Rust.

---

# Your final project should answer these interview questions

By the end, you should be able to explain:

**Why use a queue instead of processing inside the HTTP handler?**

**What happens when workers are slower than producers?**

**What's the difference between concurrency and parallelism here?**

**How do you prevent unlimited job concurrency?**

**Why shouldn't you hold a mutex across network I/O?**

**What happens if a worker crashes midway through processing?**

**How do retries create duplicate-processing problems?**

**What does idempotency mean for a job?**

**Why does Redis make the architecture distributable?**

If you can answer those from **your own implementation**, you're getting exactly the preparation you need before the load balancer.

### The point where I'd move on

You do **not** need all 17 stages before starting the load balancer.

I'd want you to reach roughly:

```text
Stage 0–10

✓ Axum
✓ mpsc
✓ spawn
✓ shared state
✓ multiple concurrent jobs
✓ Semaphore
✓ failure
✓ retries
✓ timeout
```

Then move to the **TCP proxy/load-balancer project**.

Redis, DLQs, delayed jobs, and distributed workers can be added later if you're enjoying the project.

That keeps this project as a **Tokio/concurrency training ground**, rather than letting it become your next two-month project.
