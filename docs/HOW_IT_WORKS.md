# How it works

Read this next to `JobStore.java` and `WorkerPool.java`. Together they are the heart of the project.

## 1. Life of a job

```text
QUEUED --claim--> RUNNING --> SUCCEEDED
  ^  |               |------> FAILED      (out of tries, or retrying cannot help)
  |  '-> CANCELLED   |
  '------------------'        (failed but has tries left, or its copy crashed)
```

Every arrow is one SQL statement that also checks the current status, for example
`... SET status = 'CANCELLED' WHERE id = 7 AND status = 'QUEUED'`. If two requests arrive together,
the database lets one through and the other changes no rows.

## 2. How two copies never take the same job

The simple way has a bug:

```text
Copy A: SELECT a queued job  -> job 7
Copy B: SELECT a queued job  -> job 7
Copy A: UPDATE job 7 to RUNNING
Copy B: UPDATE job 7 to RUNNING       <- both run it
```

The claim query closes that gap by finding and locking in one step:

```sql
SELECT id FROM jobs
WHERE status = 'QUEUED' AND run_at <= now()
ORDER BY priority DESC, run_at, id
LIMIT 10
FOR UPDATE SKIP LOCKED
```

- `FOR UPDATE` locks the chosen rows until the transaction ends.
- `SKIP LOCKED` makes other copies step over locked rows. Without it they would queue up behind each
  other, and only one copy could claim at a time.

**The index.** `jobs_waiting` is sorted exactly like the `ORDER BY` and contains only queued jobs. The
database reads the first few entries and stops. With a million finished jobs and a thousand queued ones,
the query took 0.05 ms, and the index was 64 kB next to a 97 MB table.

**A weak spot.** The index is sorted by priority first. Many urgent jobs that are scheduled for next
week sit at the front and must be stepped over each time. If that became a problem, future jobs could
wait in a separate status and be moved into the queue when due.

## 3. How a crash is noticed

A copy that crashes cannot say so. So each claim is only a **lease**: the job is yours for 15 seconds.
A healthy copy extends its leases every 5 seconds (the **heartbeat**). When a lease runs out, every
other copy may put the job back.

**Why 15 seconds?** Shorter means faster recovery, but a short pause, such as a slow network or garbage
collection, could look like a crash. Three heartbeats fit in a lease, so one lost beat does no harm.

**Why not a main server that watches the rest?** It could crash too. Here every copy checks for expired
leases, so there is no single point of failure apart from the database.

**Clocks.** Leases use the database's `now()`, never the clock of the app. The clocks of two servers can
differ by seconds, which would end leases too early or too late.

## 4. The frozen copy problem

This is the hardest case, and a good one to explain in an interview.

```text
Copy A claims job 7 (attempt 1), then freezes for 30 seconds
The lease runs out
Copy B claims job 7 (attempt 2) and is working on it
Copy A wakes up and says "job 7 is done"
```

Copy A does not know that it lost the job. If its message were accepted, job 7 would be marked as done
while B is still working.

So every result carries the attempt number, and is saved only
`WHERE id = 7 AND attempts = 1 AND status = 'RUNNING'`. The number is now 2, nothing matches and A is
ignored. A number like this, which only goes up and proves who the current owner is, is called a
**fencing token**.

This is also why "Try again" raises `max_attempts` and does not reset `attempts` to 0. A reset would
use old numbers again.

The heartbeat helps too: it tells A which jobs it has lost, and A interrupts their threads.

## 5. "At least once", and paying only once

Can the scheduler promise to run each job *exactly* once? No. Consider:

```text
1. Take the payment
2. (crash)
3. Save that the job is done     <- never happens
```

After a restart, nobody can tell whether step 1 happened. The choice is between running again, which may
repeat it, and not running again, which may lose it. This project runs again: **at least once**.

The handler makes repeating harmless. `PaymentHandler` inserts a row whose primary key is the job's id,
with `ON CONFLICT DO NOTHING`. The second run finds the row and changes nothing. A handler that calls a
real payment company would send the job's id as that company's idempotency key.

## 6. Retries

The wait doubles after each failure: 2 s, 4 s, 8 s, up to 5 minutes. A service that is down gets time to
recover.

Half of each wait is random (**jitter**). Suppose a mail server fails and 1,000 jobs fail with it. Without
randomness all 1,000 would come back in the same second and knock it over again.

`PermanentFailureException` skips all this. A payment of -5 will not become valid by waiting.

## 7. Threads inside one copy

- One **dispatcher** thread claims jobs.
- A fixed **pool** of 10 threads runs them.
- A **semaphore** counts free threads. The dispatcher claims only as many jobs as there are free threads.
  Otherwise jobs could wait inside a busy copy while another copy is idle.
- When a claim returns fewer jobs than asked for, the queue is empty and the dispatcher waits 500 ms. A
  job created on the same copy wakes it at once.

**A race that had to be fixed.** The heartbeat interrupts the thread of a job that was lost. But that
thread may finish at the same moment and pick up a new job, which would then be interrupted by mistake.
The interrupt therefore happens inside `ConcurrentHashMap.computeIfPresent`. While it runs, the other
thread cannot remove its entry, and it must do that before taking a new job.

**Errors.** The code catches `Throwable`, not only `Exception`. A `StackOverflowError` in one job must not
take a thread away from the rest.

## 8. Stopping a copy

On a normal stop, such as a new version being installed, a copy stops claiming, waits up to 20 seconds
for its jobs, and hands back the rest. A job that is handed back gets one extra try, because the stop was
not its fault.

After a power cut none of this runs. That is what the leases are for.

## 9. Idempotency keys

A client sends "create job", the connection drops, and it does not know whether the job was created. It
sends the request again with the same `Idempotency-Key`. A unique index on that column, with
`ON CONFLICT DO NOTHING`, means even two requests at the same instant make one job. The second gets the
first job back. The same key with different content is refused, because that is a bug in the client.

## 10. Choices

| Choice | Why | What it costs |
|---|---|---|
| PostgreSQL as the queue, not Kafka or RabbitMQ | One thing to run. Priorities, schedules and history are simple queries. | Thousands of jobs per second, not millions |
| Plain SQL, not JPA | The locking is the point of the project, so it should be visible | More typing |
| Asking every 500 ms | Simple, and works after any failure | Up to 500 ms delay for jobs created on another copy |
| Platform threads, not virtual ones | The number of jobs at once should be limited anyway | Waiting jobs each hold a thread |

## 11. What to build next

- **Ageing:** raise the priority of jobs that have waited long, so that none waits forever.
- **Cleaning up:** delete finished jobs after some days.
- **Repeating jobs,** such as "every day at 9".
- **LISTEN/NOTIFY:** PostgreSQL can tell all copies about a new job at once.
- **Limits per type,** such as at most 5 emails at the same time.
- **Login,** before this goes on the internet.

## 12. Questions to practise

1. What happens if a copy crashes after paying but before saving the result?
2. Why is `SKIP LOCKED` needed if `FOR UPDATE` already prevents double claims?
3. What goes wrong if the lease is 1 second? What about 10 minutes?
4. A copy freezes, then wakes up. Which line of code stops it from doing harm?
5. Why does the retry wait include a random part?
6. The database is down for a minute. What happens to running jobs, and to new ones?
7. How would you handle 100 times more jobs?

For number 6: running jobs finish their work but cannot save the result, so after the database returns
their leases have run out and they run again. New jobs cannot be created, and clients get an error. That
is why clients should repeat requests with an idempotency key.
