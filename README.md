# Porter

[![CI](https://github.com/vaibhavsaxena022/porter-py/actions/workflows/ci.yml/badge.svg)](https://github.com/vaibhavsaxena022/porter-py/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)
![PRs](https://img.shields.io/badge/PRs-welcome-brightgreen)

**A decorator-driven distributed job framework on AWS SQS + MongoDB.**

Annotate a class, implement one method, and Porter handles the rest — enqueueing, consuming across
threads, retries, a fallback store when enqueue fails, rate-limit handling, and per-worker routing.
It's the pattern of a Spring-style job framework, brought to Python.

> Open-sourced and generalized from an async job framework I built at work that powers AI and batch
> workloads. Fully config-driven — every endpoint and credential comes from environment variables.

---

## Table of Contents
- [Why Porter](#why-porter)
- [How It Works](#how-it-works)
- [Install](#install)
- [Quick Start](#quick-start)
- [Using Porter in Your Project](#using-porter-in-your-project)
- [Job Configuration](#job-configuration)
- [Configuration (env vars)](#configuration-env-vars)
- [Project Structure](#project-structure)
- [License](#license)

---

## Why Porter
- **Declarative** — register a worker with a single `@PorterExecutor("job")` decorator; no wiring.
- **Reliable** — jobs are persisted in MongoDB before enqueue; failed sends drop into a **fallback**
  store you can replay; consumers **retry** up to a per-job limit before giving up.
- **Scalable** — each executor runs its own SQS long-polling consumer on a daemon thread; run many
  workers and route jobs to them by **tag**.
- **Operable** — enable/disable the whole fleet with one env var; a FastAPI endpoint can gracefully
  drain consumers.

## How It Works
```
producer.send("send_email", payload)
        │
        ├─ 1. look up job config in MongoDB  (executorName → queue, retryCount, tag)
        ├─ 2. persist a job document          (status, retryCount, timestamps)
        ├─ 3. enqueue to SQS (FIFO)
        │        └─ on failure → save to FALLBACK store (replayable)
        ▼
   ┌──────────────── SQS queue ────────────────┐
   ▼
@PorterExecutor("send_email") consumer  (daemon thread, long-poll)
        ├─ receive message → resolve jobId
        ├─ execute(job_id)         ← your code
        ├─ mark complete + delete message
        └─ on error → retry up to config.retryCount, else park the job
```

## Install
```bash
git clone https://github.com/vaibhavsaxena022/porter-py.git
cd porter-py
pip install -e .
```

## Quick Start

**1. Define an executor** — subclass `BaseExecutor`, add the decorator, implement `execute`:
```python
from porter.annotation.porter_executor import PorterExecutor
from porter.executor.base_executor import BaseExecutor

@PorterExecutor("send_email")
class SendEmailExecutor(BaseExecutor):
    def execute(self, job_id: str):
        payload = self.get_payload(job_id)   # -> dict, pulled from MongoDB
        # ... do the actual work (call your email service, etc.) ...
        self.log.info(f"sent email for job {job_id}")
```

**2. Start the consumers** (discovers every registered executor and runs each on its own thread):
```python
from porter.executor.porter_executor_init import PorterExecutorInit

PorterExecutorInit().start()
```

**3. Produce jobs** from anywhere in your app:
```python
from porter.container import build_porter_dependencies

producer = build_porter_dependencies()["porter_producer"]
job_id = producer.send("send_email", {"to": "user@example.com", "template": "welcome"})
```

That's it — the job is persisted, enqueued, and picked up by the `send_email` consumer.

## Using Porter in Your Project
Porter is a **library** — you add it as a dependency and build your app on top of it.

### 1. Add it to `requirements.txt`
Not on PyPI yet, so install straight from GitHub:
```
porter @ git+https://github.com/vaibhavsaxena022/porter-py.git@main
```
Pin a tag or commit for reproducible builds (recommended): `...porter-py.git@v0.1.0`.
For local development against a checkout, use an editable install instead:
```
-e /path/to/porter-py
```
Then `pip install -r requirements.txt`.

> Once it's published to PyPI, this becomes a plain `porter>=0.1.0`.

### 2. Wire it into your app
```
your-app/
├── requirements.txt
├── jobs/                     # your executors live here
│   ├── __init__.py           # import every executor module (see note below)
│   └── send_email.py         # @PorterExecutor("send_email") class ...(BaseExecutor)
└── main.py
```
```python
# main.py
import jobs                      # ⚠️ importing registers the executors via the decorator
from porter.executor.porter_executor_init import PorterExecutorInit

if __name__ == "__main__":
    PorterExecutorInit().start()  # one consumer thread per registered executor
    # ... keep the process alive: run your web server, or block the main thread ...
```

> **Registration gotcha:** executors register through the `@PorterExecutor` decorator *at import
> time*. Make sure every executor module is imported **before** you call `.start()` — the simplest
> way is to import them all in `jobs/__init__.py`.

### 3. Produce jobs from anywhere
```python
from porter.container import build_porter_dependencies

producer = build_porter_dependencies()["porter_producer"]
producer.send("send_email", {"to": "user@example.com"})
```

## Job Configuration
Each job is described by a document in the MongoDB `job_configuration` collection. Porter looks it up
by `executorName` at both produce and consume time:

```json
{
  "id": "email-01",
  "executorName": "send_email",
  "queue": "porter-email-jobs.fifo",
  "retryCount": 3,
  "tag": "worker-a"
}
```
| Field | Purpose |
| --- | --- |
| `executorName` | matches the string in `@PorterExecutor("...")` |
| `queue` | SQS queue name for this job |
| `retryCount` | max retries before a job is parked |
| `tag` | *(optional)* comma-separated worker tags — see `PORTER_TAG` |

## Configuration (env vars)
| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `MONGO_PORTER_URI` | ✅ | — | Mongo connection string (include the default DB) |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_REGION` | ✅* | — | Standard boto3 credentials (*or an IAM role) |
| `PORTER_ENABLED` | | on | set to `FALSE` to disable all consumers |
| `PORTER_TAG` | | — | only start executors whose config `tag` contains this value |
| `SERVER_PORT` | | `8000` | port recorded on each job as `executedBy` |
| `AWS_SQS_MAX_CONNECTIONS` | | `100` | SQS client connection pool size |
| `AWS_SQS_WAITING_TIMEOUT` | | `2000` | SQS connect timeout (ms) |

See [`.env.example`](.env.example). Credentials are never hardcoded.

## Project Structure
```
porter/
├── annotation/      @PorterExecutor decorator + executor registry
├── executor/        BaseExecutor (consumer loop, retry), init/bootstrap, listener
├── config/          SQS client configuration
├── container.py     dependency wiring (Mongo, SQS, repos, producer, service)
├── porter_producer.py   enqueue + persist + fallback
├── repository/      MongoDB repos (job, job_configuration, fallback) + status enum
├── service/         job-status helpers
├── facade/          batch/query operations + graceful consumer shutdown
├── controller/      optional FastAPI routes (e.g. drain consumers)
├── dto/             data transfer objects
├── helper/          API response wrapper
├── exception/       execution + rate-limit exceptions
└── utils/           validators, constants, logging MDC
```

## License
Released under the [MIT License](LICENSE). Built by [Vaibhav Saxena](https://github.com/vaibhavsaxena022).
