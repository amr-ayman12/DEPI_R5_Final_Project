"""Record one row per job execution in dq.pipeline_runs (shown on the dashboards)."""
from __future__ import annotations

import json
import time
from datetime import date

from common import db


class JobRun:
    """Usage:
        with JobRun(spark, run_id, "clean", run_date) as run:
            ...
            run.rows_in, run.rows_out = 10, 9
            run.details["rejected"] = 1
    A failure is recorded as status='failed' and then re-raised (the task still fails).
    Logging problems never hide the job's own result.
    """

    def __init__(self, spark, run_id: str, job_name: str, run_date: date):
        self.spark, self.run_id, self.job_name, self.run_date = spark, run_id, job_name, run_date
        self.rows_in = self.rows_out = None
        self.details: dict = {}

    def __enter__(self):
        self._t0 = time.time()
        return self

    def __exit__(self, exc_type, exc, tb):
        status = "failed" if exc_type else "success"
        if exc is not None:
            self.details["error"] = f"{exc_type.__name__}: {exc}"[:1000]
        duration = round(time.time() - self._t0, 2)
        self.details["duration_sec"] = duration
        print(f"[RUN] {self.job_name} {self.run_date} {status} in {duration}s "
              f"rows_in={self.rows_in} rows_out={self.rows_out} {self.details}", flush=True)
        try:
            with db.connection(self.spark) as conn:
                db.execute(
                    conn,
                    "INSERT INTO dq.pipeline_runs (run_id, job_name, run_date, status, rows_in, rows_out, "
                    "duration_sec, details, finished_at) VALUES (?, ?, CAST(? AS date), ?, ?, ?, ?, CAST(? AS jsonb), now()) "
                    "ON CONFLICT (run_id, job_name) DO UPDATE SET status = EXCLUDED.status, "
                    "rows_in = EXCLUDED.rows_in, rows_out = EXCLUDED.rows_out, duration_sec = EXCLUDED.duration_sec, "
                    "details = EXCLUDED.details, finished_at = now()",
                    (self.run_id, self.job_name, self.run_date.isoformat(), status,
                     self.rows_in, self.rows_out, duration, json.dumps(self.details, default=str)),
                )
        except Exception as log_error:  # never mask the job's own outcome
            print(f"[WARN] could not write dq.pipeline_runs: {log_error}", flush=True)
        return False


def default_run_id(job: str, run_date: date) -> str:
    return f"manual__{run_date.isoformat()}__{int(time.time())}"
