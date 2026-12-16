# Job scheduler

Apps often have work that should not make a user wait: sending an email, building a report, taking a
payment from a slow bank. This service accepts such jobs, runs them in the background at the right
time, tries again when they fail, and **does not lose them when a server crashes**.

Built with Java 21, Spring Boot 4 and PostgreSQL.

![One of three copies has been killed. Its ten jobs are about to move to the others.](docs/dashboard.png)

## What it does

- **Runs on several servers at once.** Copies of the app share one queue, and two never take the same
  job.
- **Survives crashes.** If a copy dies, the others notice and run its jobs again.
- **Retries with growing waits,** and stops early when trying again cannot help.
- **Priorities and scheduling.** Urgent jobs go first, and a job can be set for later.
- **Safe to send twice.** A request repeated with the same idempotency key makes one job.
- **Clean shutdown.** A copy that is stopped finishes its work or hands it back.
- **Live dashboard** with every copy, every thread and the history of each job.

## Does it work?

`scripts/crash_test.py` starts three copies, gives them 1,000 pretend payments and kills one copy in
the middle, with no chance to clean up. GitHub runs it on every push.

```text
Killed copy vm-a4c150 while it was running 10 jobs
The other copies took over its jobs after 5.3 s (the lease is 5 s)

Jobs succeeded      1000 of 1000
Jobs run again      10
Payments made       1000 of 1000
Total amount paid   500500 of 500500

PASSED: nothing lost, nothing paid twice
```

There are also 38 automated tests, which use a real PostgreSQL. One has 16 threads race for 3,000 jobs
and checks that no job is taken twice.

### Speed

Measured with `scripts/benchmark.py` on one machine with 2 CPU cores, which also ran the database.
Each copy has 10 threads.

| Jobs | 1 copy | 2 copies | 3 copies |
|---|---|---|---|
| Wait 50 ms each, like a call to another service | 178 per second | 332 per second | 475 per second |
| Do almost nothing | 1,857 per second | 1,596 per second | 1,388 per second |

With jobs that wait, as most real ones do, more copies mean more work done. Empty jobs only measure
the overhead, and there more copies just compete for the same two cores.

## How it works

```mermaid
flowchart LR
  C["Client"] -->|POST /api/jobs| A["Any copy of the app"]
  A --> DB[("PostgreSQL<br/>jobs table = the queue")]
  DB -->|claim| W1["Copy 1<br/>10 threads"]
  DB -->|claim| W2["Copy 2<br/>10 threads"]
  DB -->|claim| W3["Copy 3<br/>10 threads"]
  W1 & W2 & W3 -->|"heartbeat, result"| DB
```

1. A job is a row in the `jobs` table.
2. A copy with free threads **claims** due jobs. `FOR UPDATE SKIP LOCKED` lets many copies do this at
   once without taking the same row.
3. A claim comes with a **lease**, which the copy keeps extending while it is alive.
4. If a lease runs out, the copy must have died, and any other copy puts the job back in the queue.
5. If a frozen copy wakes up and reports an old result, its **attempt number** no longer matches and
   the result is ignored.

[docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md) explains each part and why it was chosen.

## Run it

### With Docker

```bash
cp .env.example .env        # then open .env and choose a password
docker compose up --build
```

Open <http://localhost:8081>. Add 50 payments, then kill one of the other copies to see its jobs move:

```bash
docker kill $(docker compose ps -q app | tail -1)
```

If the page stops answering, that was the copy serving it. Open port 8082 or 8083 instead.

### Without Docker

You need Java 21 and PostgreSQL. Create a database and a user, for example in pgAdmin or `psql`:

```sql
CREATE USER jobs PASSWORD 'choose-one';
CREATE DATABASE jobs OWNER jobs;
```

```bash
# Mac or Linux
export DB_PASSWORD=choose-one
./mvnw package -DskipTests
java -jar target/job-scheduler.jar
```

```powershell
# Windows PowerShell
$env:DB_PASSWORD = "choose-one"
.\mvnw.cmd package -DskipTests
java -jar target\job-scheduler.jar
```

Open <http://localhost:8080>. For a second copy, use another terminal with the same password and add
`--server.port=8081`.

### Tests

```bash
./mvnw test                             # needs no database, the tests bring their own
python scripts/crash_test.py            # needs the database and a built app
python scripts/benchmark.py
```

## API

| Request | What it does |
|---|---|
| `POST /api/jobs` | Creates a job. Optional header: `Idempotency-Key` |
| `GET /api/jobs?status=&before=&limit=` | Lists jobs, newest first |
| `GET /api/jobs/{id}` | One job and every try so far |
| `POST /api/jobs/{id}/cancel` | Cancels a job that has not started |
| `POST /api/jobs/{id}/retry` | Gives a failed job three more tries |
| `GET /api/overview` | Totals and running copies |

```bash
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" -H "Idempotency-Key: order-42" \
  -d '{"type": "demo.payment", "payload": {"amount": 500}, "priority": 8, "runAt": "2027-01-01T09:00:00Z"}'
```

Only `type` is required. `priority` goes from 0 to 9 (default 5) and `maxAttempts` from 1 to 20
(default 5).

### Adding a job type

```java
@Component
class ReportHandler implements JobHandler {
    public String type() { return "report"; }

    public void run(Job job) throws Exception {
        // Do the work. Throw to have it tried again.
    }
}
```

A job can run more than once, so a handler must be safe to repeat. `PaymentHandler` shows how.

## Limits

- The demo jobs are pretend. No money or email is sent.
- There is no login. Do not put this on the open internet as it is.
- A steady stream of urgent jobs can keep less important ones waiting forever.
- Finished jobs are never deleted.
- If PostgreSQL is down, nothing runs, and new jobs are refused. Existing jobs are safe: in a test with a
  60-second outage, all 600 finished after it came back.

## Code

```text
src/main/java/.../scheduler/
  job/JobStore.java        all SQL: claim, renew, finish, recover
  job/JobService.java      rules for creating, cancelling and retrying
  worker/WorkerPool.java   threads, heartbeat, recovery, shutdown
  worker/Backoff.java      how long to wait before a retry
  api/                     the HTTP API
  demo/                    two pretend job types
src/main/resources/
  db/migration/            the tables
  static/                  the dashboard, in plain JavaScript
scripts/                   crash test and benchmark
```

[MIT License](LICENSE)
