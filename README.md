# Temporal from Zero: temporal-from-zero

[![ci](https://github.com/oddlyyogi/temporal-from-zero/actions/workflows/ci.yml/badge.svg)](https://github.com/oddlyyogi/temporal-from-zero/actions/workflows/ci.yml)

The code for the **Temporal** video course, in Python. One project, the **order pipeline of a small online shop**,
grows chapter by chapter: a script that loses money when it crashes becomes a durable workflow with retries and a
saga, then gains signals, queries and updates, durable timers, child workflows per parcel, a loyalty account that runs
for years with continue-as-new, patching and worker versioning, schedules, metrics, logs and traces, a payments team
behind a Nexus endpoint, workers in containers, and finally a full test suite with replay tests and CI.

The root of this repository is the latest finished project. Each chapter's finished project is in [`chapters/`](chapters).
The shop simulator's data (`data/`), reports (`reports/`) and the development server's database (`temporal.db`) are
not committed; they are created when the code runs.

| # | Chapter | Folder |
|---|---------|--------|
| 1 | Why Crashed Scripts Lose Money | [chapters/01-why-crashed-scripts-lose-money](chapters/01-why-crashed-scripts-lose-money) |
| 2 | Refund When Shipping Fails | [chapters/02-refund-when-shipping-fails](chapters/02-refund-when-shipping-fails) |
| 3 | Talk to a Running Order | [chapters/03-talk-to-a-running-order](chapters/03-talk-to-a-running-order) |
| 4 | Timers That Survive Restarts | [chapters/04-timers-that-survive-restarts](chapters/04-timers-that-survive-restarts) |
| 5 | One Order, Many Parcels | [chapters/05-one-order-many-parcels](chapters/05-one-order-many-parcels) |
| 6 | A Workflow That Runs for Years | [chapters/06-a-workflow-that-runs-for-years](chapters/06-a-workflow-that-runs-for-years) |
| 7 | Ship Code Without Breaking Orders | [chapters/07-ship-code-without-breaking-orders](chapters/07-ship-code-without-breaking-orders) |
| 8 | See Everything Your Workflows Do | [chapters/08-see-everything-your-workflows-do](chapters/08-see-everything-your-workflows-do) |
| 9 | Run It Like Production | [chapters/09-run-it-like-production](chapters/09-run-it-like-production) |
| 10 | Prove It Works Before Shipping | [chapters/10-prove-it-works-before-shipping](chapters/10-prove-it-works-before-shipping) |

## Run it

```bash
temporal server start-dev --db-filename temporal.db &     # Temporal CLI 1.10.1, Web UI on localhost:8233
python3.14 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
temporal operator namespace create --namespace payments
temporal operator nexus endpoint create --name payments-endpoint \
  --target-namespace payments --target-task-queue payments
python -m paymentsvc.worker &                             # the payments team's worker
python -m orderflow.warehouse &                           # packing, on the warehouse queue
python -m orderflow.worker &                              # orders, parcels, loyalty
python -m orderflow.start_order 1001                      # one order: one lamp, paid by card
pytest -q -m "not integration"                            # unit, activity, workflow and replay tests
```

Each chapter's commands are run in the order shown in its video. `docker compose up -d --build` runs the server and
all three workers in containers (chapter 9 onwards).

## Versions

Temporal CLI 1.10.1 (Server 1.32.2), temporalio 1.37.0 (Python SDK), nexus-rpc 1.5.0, pytest 9.2.0,
pytest-asyncio 1.5.0, ruff 0.17.6, OpenTelemetry SDK 1.46.1, Python 3.14.

## License

MIT
