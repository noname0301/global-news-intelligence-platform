"""Entry point for the batch analytics jobs: one Compose service, the job name as argument.

    docker compose run --rm spark-analytics a6            # join, pivot and plan study
    docker compose run --rm spark-analytics a6 --repeat 3
    docker compose run --rm spark-analytics a2            # MLlib conflict classifier

Analytics jobs read the Silver / Gold / ref Iceberg tables and write lakehouse.analytics.*.
They are downstream only (Kappa rule 6): nothing they write feeds the dashboard's event counts.
For meaningful timings, stop the streaming jobs first (they share the Spark worker's cores):
    docker compose stop spark-bronze spark-silver spark-gold
"""
from __future__ import annotations

import sys

JOBS = {
    "a6": "analytics.a6_join_study",
    "a2": "analytics.a2_conflict_classifier",
}


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in JOBS:
        print(__doc__)
        print(f"unknown or missing job; choose one of: {', '.join(JOBS)}", file=sys.stderr)
        return 2
    module = __import__(JOBS[argv[0]], fromlist=["main"])
    return module.main(argv[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
