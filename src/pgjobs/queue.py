"""The queue: one table, with leases so that jobs survive worker crashes."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

SCHEMA = """
create table if not exists pgjobs (
    id bigint generated always as identity primary key,
    kind text not null,
    payload jsonb not null,
    status text not null default 'ready' check (status in ('ready', 'running', 'done', 'failed')),
    unique_key text,
    attempts int not null default 0,
    max_attempts int not null check (max_attempts > 0),
    run_at timestamptz not null default now(),  -- when running: the end of the lease
    last_error text,
    created_at timestamptz not null default now(),
    finished_at timestamptz
);
create index if not exists pgjobs_next on pgjobs (run_at, id) where status in ('ready', 'running');
create unique index if not exists pgjobs_unique on pgjobs (kind, unique_key)
    where status in ('ready', 'running');
"""


@dataclass(frozen=True)
class Job:
    id: int
    kind: str
    payload: Any
    attempt: int
    max_attempts: int


class Queue:
    """Pass a connection in autocommit mode, or manage transactions yourself."""

    def __init__(self, conn: psycopg.Connection) -> None:
        self._conn = conn

    def create_table(self) -> None:
        self._conn.execute(SCHEMA)

    def enqueue(
        self,
        kind: str,
        payload: Any,
        *,
        delay_seconds: float = 0,
        max_attempts: int = 5,
        unique_key: str | None = None,
    ) -> int | None:
        """Add a job and return its id, or None if the same unique_key is already waiting."""
        row = self._conn.execute(
            "insert into pgjobs (kind, payload, run_at, max_attempts, unique_key)"
            " values (%s, %s, clock_timestamp() + make_interval(secs => %s), %s, %s)"
            " on conflict (kind, unique_key) where status in ('ready', 'running')"
            " do nothing returning id",
            [kind, Jsonb(payload), delay_seconds, max_attempts, unique_key],
        ).fetchone()
        return row[0] if row else None

    def claim(self, kinds: Sequence[str], lease_seconds: float = 60) -> Job | None:
        """Take the next due job. It returns to the queue if the lease runs out."""
        # A worker that crashed on the last attempt leaves a job that nobody may retry.
        self._conn.execute(
            "update pgjobs set status = 'failed', finished_at = clock_timestamp(),"
            " last_error = coalesce(last_error || ' / ', '') || 'lease expired'"
            " where id in (select id from pgjobs where status = 'running'"
            "  and run_at <= clock_timestamp() and attempts >= max_attempts"
            "  for update skip locked)"
        )
        row = self._conn.execute(
            "update pgjobs set status = 'running', attempts = attempts + 1,"
            " run_at = clock_timestamp() + make_interval(secs => %s)"
            " where id = (select id from pgjobs where status in ('ready', 'running')"
            "  and run_at <= clock_timestamp() and attempts < max_attempts and kind = any(%s)"
            "  order by run_at, id for update skip locked limit 1)"
            " returning id, kind, payload, attempts, max_attempts",
            [lease_seconds, list(kinds)],
        ).fetchone()
        return Job(*row) if row else None

    def _update(self, job: Job, change: str, values: Sequence[Any] = ()) -> bool:
        # Matching the attempt number stops a slow worker that lost its lease from
        # overwriting the result of the worker that took over.
        cursor = self._conn.execute(
            f"update pgjobs set {change} where id = %s and status = 'running' and attempts = %s",
            [*values, job.id, job.attempt],
        )
        return cursor.rowcount == 1

    def extend(self, job: Job, lease_seconds: float = 60) -> bool:
        """Keep a long job. False means the lease was lost, so stop working on it."""
        return self._update(
            job, "run_at = clock_timestamp() + make_interval(secs => %s)", [lease_seconds]
        )

    def complete(self, job: Job) -> bool:
        return self._update(job, "status = 'done', finished_at = clock_timestamp()")

    def fail(self, job: Job, error: str, retry_seconds: float) -> bool:
        """Schedule a retry, or mark the job as failed after its last attempt."""
        if job.attempt >= job.max_attempts:
            return self._update(
                job,
                "status = 'failed', finished_at = clock_timestamp(), last_error = %s",
                [error],
            )
        return self._update(
            job,
            "status = 'ready', last_error = %s,"
            " run_at = clock_timestamp() + make_interval(secs => %s)",
            [error, retry_seconds],
        )

    def counts(self) -> dict[str, int]:
        return dict(self._conn.execute("select status, count(*) from pgjobs group by status"))
