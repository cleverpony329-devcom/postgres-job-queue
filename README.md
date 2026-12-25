# postgres-job-queue

Background jobs for Python apps that already use PostgreSQL. There is no Redis or message broker to run.

- **Safe with many workers:** two workers never hold the same job at the same time
- **Survives crashes:** an unfinished job returns to the queue when its lease runs out
- **Retries** with growing, randomised delays
- **Transactional:** add a job in the same transaction as your data, and both are saved or neither is

## Example

Requires Python 3.11 or later.

```bash
git clone https://github.com/cleverpony329-devcom/postgres-job-queue.git
pip install ./postgres-job-queue
```

```python
import psycopg
from pgjobs import Queue, Worker

conn = psycopg.connect("postgresql://localhost/shop", autocommit=True)
queue = Queue(conn)
queue.create_table()

with conn.transaction():
    conn.execute("insert into orders (id) values (1)")
    queue.enqueue("receipt", {"order": 1}, unique_key="order-1")

def send_receipt(job):
    print("Sending receipt for order", job.payload["order"])

Worker(queue, {"receipt": send_receipt}).run()
```

Give each worker its own connection.

## What you need to know

- **A job can run more than once.** If a worker finishes the work but crashes before saying so, the job runs again. Make handlers safe to repeat.
- **Set the lease longer than the job.** For long jobs, call `queue.extend(job)` now and then. If it returns `False`, another worker has taken over.
- **`unique_key`** prevents duplicates only while a job is waiting or running. The same key can be used again afterwards.

## How it works

Workers claim jobs with `FOR UPDATE SKIP LOCKED`, so they skip rows that another worker is claiming instead of waiting. Each claim raises the attempt number, and results are only accepted for the current attempt. That stops a slow worker from overwriting the result of the one that replaced it.

## Limitations

- Workers check for jobs once a second by default, so this suits background work, not instant messaging.
- Finished jobs stay in the table. Delete old ones on a schedule.
- No recurring jobs, priorities or dashboard.

## Development

Tests need a PostgreSQL database and use their own schema, `pgjobs_test`. One test runs 200 jobs across six workers.

```bash
pip install -e ".[dev]"
export TEST_DATABASE_URL=postgresql://postgres:test@localhost:5432/postgres
ruff check . && pytest
```

## License

MIT
