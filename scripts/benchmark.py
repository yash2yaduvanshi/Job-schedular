"""Measures how many jobs per second are claimed, run and saved.

    python scripts/benchmark.py --jobs 20000
    python scripts/benchmark.py --jobs 3000 --work-ms 50

Without --work-ms the jobs do almost nothing, so this measures the scheduler and the database. With
it, each job waits that long, as if calling another service. All jobs are created first and become
due at the same moment.
"""

import argparse
import time
from datetime import datetime, timedelta, timezone

from cluster import create_jobs, start_copies, unfinished


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=20_000)
    parser.add_argument("--work-ms", type=int, default=0)
    parser.add_argument("--copies", type=int, nargs="+", default=[1, 2, 3])
    args = parser.parse_args()

    for count in args.copies:
        copies = start_copies(count)
        try:
            if unfinished(copies[0].url):
                raise SystemExit("The database still has unfinished jobs. Use an empty one.")
            wait = 5 + args.jobs / 500  # time to create them all before any is due
            due = datetime.now(timezone.utc) + timedelta(seconds=wait)
            body = {"type": "demo.payment", "runAt": due.isoformat(),
                    "payload": {"amount": 1, "workMillis": args.work_ms}}
            create_jobs(copies, [body] * args.jobs)
            spare = due.timestamp() - time.time()
            if spare < 0:
                raise SystemExit("Creating the jobs took too long. Use fewer.")
            time.sleep(spare)
            while unfinished(copies[0].url):
                time.sleep(0.05)
            seconds = time.time() - due.timestamp()
            print(f"{count} {'copy' if count == 1 else 'copies'}: {args.jobs} jobs in {seconds:.1f} s,"
                  f" {args.jobs / seconds:,.0f} jobs per second", flush=True)
        finally:
            for copy in copies:
                copy.kill()


if __name__ == "__main__":
    main()
