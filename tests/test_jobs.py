import os
import threading
import time

import psycopg
import pytest

from pgjobs import Queue, Worker
from pgjobs.worker import backoff


def connect():
    # The tests work in a schema of their own, "pgjobs_test".
    return psycopg.connect(
        os.environ["TEST_DATABASE_URL"], autocommit=True, options="-c search_path=pgjobs_test"
    )


@pytest.fixture
def conn():
    with connect() as conn:
        conn.execute("drop schema if exists pgjobs_test cascade; create schema pgjobs_test")
        Queue(conn).create_table()
        yield conn
        conn.execute("drop schema pgjobs_test cascade")


@pytest.fixture
def queue(conn):
    return Queue(conn)


def worker(queue, handler, **options):
    return Worker(queue, {"mail": handler}, **{"delay": lambda attempt: 0, **options})


def test_runs_a_job_once(queue):
    queue.enqueue("mail", {"to": "Ada"})
    seen = []
    w = worker(queue, lambda job: seen.append(job.payload))
    assert [w.run_once(), w.run_once()] == [True, False]
    assert seen == [{"to": "Ada"}] and queue.counts() == {"done": 1}


def test_ignores_other_kinds_and_future_jobs(queue):
    queue.enqueue("other", {})
    queue.enqueue("mail", {}, delay_seconds=60)
    assert queue.claim(["mail"]) is None


def test_retries_then_fails(queue, conn):
    queue.enqueue("mail", {}, max_attempts=2)

    def broken(job):
        raise RuntimeError(f"attempt {job.attempt}")

    w = worker(queue, broken)
    assert [w.run_once() for _ in range(3)] == [True, True, False]
    row = conn.execute("select status, attempts, last_error from pgjobs").fetchone()
    assert row == ("failed", 2, "RuntimeError: attempt 2")


def test_job_returns_after_a_crash_and_the_late_worker_is_ignored(queue):
    queue.enqueue("mail", {})
    late = queue.claim(["mail"], lease_seconds=0.05)
    assert queue.claim(["mail"]) is None
    time.sleep(0.1)
    current = queue.claim(["mail"])
    assert (current.id, current.attempt) == (late.id, 2)
    assert not queue.complete(late) and not queue.extend(late)
    assert queue.complete(current)


def test_crash_on_the_last_attempt_is_marked_failed(queue):
    queue.enqueue("mail", {}, max_attempts=1)
    queue.claim(["mail"], lease_seconds=0)
    assert queue.claim(["mail"]) is None
    assert queue.counts() == {"failed": 1}


def test_unique_key_applies_until_the_job_finishes(queue):
    assert queue.enqueue("mail", {}, unique_key="a")
    assert queue.enqueue("mail", {}, unique_key="a") is None
    assert queue.enqueue("mail", {}, unique_key="b")
    worker(queue, lambda job: None).run_once()
    assert queue.enqueue("mail", {}, unique_key="a")


def test_job_is_undone_with_its_transaction(queue, conn):
    with pytest.raises(ZeroDivisionError), conn.transaction():
        queue.enqueue("mail", {})
        raise ZeroDivisionError
    assert queue.counts() == {}


def test_parallel_workers_never_share_a_job(queue):
    for number in range(200):
        queue.enqueue("mail", number)
    seen = []

    def work():
        with connect() as own:
            w = worker(Queue(own), lambda job: seen.append(job.payload))
            while w.run_once():
                pass

    threads = [threading.Thread(target=work) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert sorted(seen) == list(range(200))


def test_stop_ends_the_loop(queue):
    queue.enqueue("mail", {})
    w = worker(queue, lambda job: w.stop())
    thread = threading.Thread(target=w.run)
    thread.start()
    thread.join(5)
    assert not thread.is_alive() and queue.counts() == {"done": 1}


def test_backoff_grows_to_a_limit():
    assert 1 <= backoff(1) <= 2 and 4 <= backoff(3) <= 8
    assert 1800 <= backoff(10_000) <= 3600
