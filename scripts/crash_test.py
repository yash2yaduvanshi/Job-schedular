"""Kills one of three copies while it is working, then checks that no job was lost or paid twice.

    python scripts/crash_test.py --jobs 1000 --work-ms 200
"""

import argparse
import sys
import time

from cluster import all_jobs, call, create_jobs, start_copies, unfinished

LEASE_SECONDS = 5


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--work-ms", type=int, default=200, help="how long each pretend payment takes")
    args = parser.parse_args()

    copies = start_copies(3, **{"scheduler.lease": f"{LEASE_SECONDS}s"})
    try:
        victim, survivor = copies[0], copies[1]
        if unfinished(survivor.url):
            raise SystemExit("The database still has unfinished jobs. Use an empty one.")
        paid_before = call(f"{survivor.url}/api/demo/payments")
        victim_id = call(f"{victim.url}/api/overview")["answeredBy"]

        bodies = [{"type": "demo.payment", "payload": {"amount": i, "workMillis": args.work_ms}}
                  for i in range(1, args.jobs + 1)]
        ids = create_jobs(copies, bodies)
        print(f"Started 3 copies and created {len(ids)} jobs")

        while not (held := running_on(survivor.url, victim_id)):
            if not unfinished(survivor.url):
                raise SystemExit("All jobs ended before the kill. Use more jobs or a longer --work-ms.")
            time.sleep(0.05)
        victim.kill()
        killed_at = time.time()
        print(f"Killed copy {victim_id} while it was running {held} jobs")

        while held := running_on(survivor.url, victim_id):
            time.sleep(0.1)
        print(f"The other copies took over its jobs after {time.time() - killed_at:.1f} s"
              f" (the lease is {LEASE_SECONDS} s)")
        while unfinished(survivor.url):
            time.sleep(0.2)

        jobs = [j for j in all_jobs(survivor.url, min(ids)) if j["id"] in set(ids)]
        succeeded = sum(j["status"] == "SUCCEEDED" for j in jobs)
        repeated = sum(j["attempts"] > 1 for j in jobs)
        paid = call(f"{survivor.url}/api/demo/payments")
        count = paid["count"] - paid_before["count"]
        total = paid["total"] - paid_before["total"]
        expected_total = args.jobs * (args.jobs + 1) // 2
        print(f"\nJobs succeeded      {succeeded} of {args.jobs}")
        print(f"Jobs run again      {repeated}")
        print(f"Payments made       {count} of {args.jobs}")
        print(f"Total amount paid   {total} of {expected_total}")
        passed = succeeded == count == args.jobs and total == expected_total and repeated > 0
        print("\nPASSED: nothing lost, nothing paid twice" if passed else "\nFAILED")
        return 0 if passed else 1
    finally:
        for copy in copies:
            copy.kill()


def running_on(url, worker):
    return sum(job["claimedBy"] == worker for job in call(f"{url}/api/overview")["running"])


if __name__ == "__main__":
    sys.exit(main())
