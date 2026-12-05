# Module Contracts

What each module owns and may assume about the others. These boundaries are what let most of the test suite run
without a server, Docker or Postgres. If you need an import this says shouldn't exist, the code probably belongs
elsewhere; if the contract really should change, change this file in the same PR.

## Imports

```
state            imports nothing from sunbeam
db ────────────► state
stage ─────────► state, db         (ingress stages only, for the InfluxDB reader)
config ────────► db
orchestration ─► config

pipeline ──────► config, db, state, stage, orchestration     (the worker: sunbeam.py)
server ────────► config, db, stage                           (the server: server/main.py)
```

Nothing imports `pipeline` or `server`; each is assembled into one of the two processes. The worker and server meet
only over HTTP: `orchestration.OrchestratorClient` calls the `/workers/*` routes that `server/routes/workers.py`
answers, and neither imports the other. So the server's tests never import `orchestration`, and a worker image never
installs the `server` extra.

## Processes

```
                                                  ┌──────────────────────┐
                                                  │  Dashboard / other   │
                                                  │  HTTP clients        │
                                                  └──────────┬───────────┘
                                                             │  HTTP + SSE: /events, /workers,
                                                             │  /events/{name}/data (query + stream)
                                                             ▼
┌──────────────────┐     HTTP: register,          ┌───────────────────────┐  Docker API: launch,
│     Worker       │     heartbeat,               │       Server          │  inspect logs, kill    ┌────────────────┐
│  (sunbeam.py,    │◄─── permission, ──────────►  │   (server/, one       │◄──────────────────────►│  Docker daemon │
│  one process     │     complete, metrics        │    FastAPI process)   │                        └────────────────┘
│  per running     │     (skipped entirely        └─────────┬─────────────┘
│  event)          │     in --serverless mode)              │
└───┬───────────┬──┘                                        │ reads/writes vehicles, events,
    │           │                                           │ signals, worker runs, connections
    │           │  writes sample rows;                      ▼
    │           │  reads for preflight checks    ┌───────────────────────────┐
    │           └───────────────────────────────►│  Postgres / TimescaleDB   │
    │                                            └───────────────────────────┘
    │  reads raw CAN
    ▼
┌────────────────────────┐
│      InfluxDB          │
│  (via Tailscale VPN)   │
└────────────────────────┘
```

A worker launched from the dashboard is a container the Docker daemon runs for the server: the Docker API arrow is
how the server starts, inspects and kills it, and the worker inside still talks to Postgres, InfluxDB and the server
as drawn. The server and workers each connect to Postgres directly: samples never pass through the server. The calls
behind the worker-server arrow are described in [`orchestration`](#orchestration) below. See
[`USAGE.md`](USAGE.md#the-three-ways-a-cli-worker-can-run) for the three ways a worker can run, including with no
server at all.

## `config`

**Owns** reading the environment, and loading what a worker needs from the database.

- `Context` (`config/context.py`) reads connection details from the environment each time a property is accessed:
  `sunbeam_db`, `telemetry_db` (`SUNBEAM_INFLUX_*`, raising if one is unset), `sunbeam_server`, and the server's
  settings for the workers it launches. `TelemetryDB.as_env()` turns a connection back into those variables.
- `SignalManager` syncs each event's localized signals into the database at server startup (create by name, never
  delete); `add_signals` does the same for one event when it's created or edited.
- `load_event(engine, name)` (`config/events.py`) is how a worker reads its event, which exists only in the
  database: its window, edition and stages.

**Contract**
- The environment is the only source of connection details: code calls `Context()` instead of having them passed
  down, and a worker never looks up its InfluxDB connection (the server resolves the dashboard's choice and passes
  it in). This is the codebase's one deliberate global; don't add another. Tests set the variables with
  `monkeypatch`.
- `config` imports only `db`.

## `db`

**Owns** the schema (`db/sunbeamdb/models.py`, built by [Alembic](ALEMBIC.md)), time helpers (`db/timeutil.py`),
writing samples, and reading InfluxDB (`db/telemetrydb/`: `TelemetryReader`, a cursor through an event's telemetry
that reads a window at a time, and the connection check the server and worker preflight share).

`EventWriter` writes an event's samples, checkpoint and run log, a batch per transaction. It loads samples with
Postgres's `COPY`, 3-4 times faster than any `INSERT` (its docstring explains how, for anyone who knows only
SQLAlchemy); on SQLite, in the tests, it uses a plain insert. Three things make it safe to stop, retry and resume:

- **One writer.** Creating it claims the event (the `owner` of its `event_checkpoint` row), failing with `EventBusy`
  while another worker holds it, and every batch checks the claim still stands (`Superseded` otherwise). An owner
  silent for 30 s can be replaced, and the server's watchdog releases the claim straight away once it sees the
  worker's container has exited or been killed.
- **Replace as you go.** Each batch first deletes the samples the event already has in the span it covers, so a
  reprocess never empties an event up front, and a batch written twice changes nothing.
- **Checkpoint with the data.** A checkpoint commits in the same transaction as every sample before it.

`QueuedEventWriter` puts a bounded queue and flush thread in front of it: frames are never dropped (a full queue
blocks), a batch is retried while the database is away, a dead flush thread makes the next write or `close()` raise
`WriterThreadError`, and `close()` waits for everything queued.

| Table | Holds |
|---|---|
| `vehicle` | One row per car, created in the dashboard. One with events can't be deleted. |
| `event` | One per race or session, created in the dashboard. `stages` are the edition's stages it runs. Its status isn't stored: the server derives it from the event's runs and checkpoint (`event_service.progress_of`), so it's right however a run ended. |
| `event_checkpoint` | One per event: how far it's processed (`watermark`, `complete`), the `state` a worker resumes from, and which worker owns it. Written by the worker with its samples. `state` is opaque to the server: its shape belongs to the worker's code (`pipeline/checkpoint.py`), which may be newer. |
| `run_log` | The worker's log: everything it logs, DEBUG included, but its timing lines (METRICS, between DEBUG and INFO); stage entries with the stage and event time. The dashboard's worker log. |
| `signal` | One per signal the event's date has a localization for, with unit, frequency and source. |
| `worker_run` | One per worker, ever: what the server supervises. `kind` is `container` (launched) or `external` (registered itself). A unique index allows one active run per event. |
| `connection` | InfluxDB connections a worker can be launched with. |
| `sample` | The output: one row per `(event, signal, ts)`, for every value ingress or a stage produced, and every debug value a stage emitted. `ts` is always a scheduler tick. |

**`sample` is a TimescaleDB hypertable**, split into one-day chunks on `ts`, and indexed on
`(event_id, signal_id, ts DESC)` and `(event_id, ts DESC)`, the shapes `server/services/data_service.py` queries.
Writes only touch the current chunk's indexes, and a windowed read only visits the chunks it overlaps, so both stay
fast as years of data accumulate. Code reads and writes it as an ordinary table. What that obliges:

- Its primary key is `(event_id, signal_id, ts)` rather than an `id`, because TimescaleDB requires every unique
  constraint on a hypertable to include the partitioning column.
- The database must be the `timescale/timescaledb` image; on plain Postgres the baseline migration fails.
- The chunk interval suits today's volume. Revisit it if the signal count, rates, or concurrent events grow by an
  order of magnitude.
- SQLite, which the default tests use, has none of this. Hypertable behavior is tested in `tests/postgres/`.

**Contract**
- `models.py` is the one definition of the schema; the server and workers both import it.
- The writers implement `pipeline/protocols.py`'s `FrameWriter`/`BatchWriter`, and the pipeline depends on
  those protocols, so tests use a `RecordingWriter` instead.
- `db` imports only `state`. (`queued_writer.py` imports `pipeline.protocols` for type checking only; a real import
  would be circular.)

## `state`

**Owns** `State`, the latest value of every signal, and `Frame`/`FrameView`, a stage's view of it.

- `State` is a dict behind one lock, with no idea of stages or the database. It's how stages exchange values:
  `Pipeline.run` reads a frame from it before each stage and writes the outputs back after. A signal with no value
  at the moment is NaN, for its readers to deal with; it's absent only until first produced, and its readers
  wait until then. `snapshot()`/`restore()` are what a checkpoint keeps of it.
- A stage sees only the frame for its own inputs and outputs, so it can be tested with a bare `FrameView`.
- `state` imports nothing from sunbeam.

## `stage`

**Owns** the `Stage` base class, its triggers (`Every`, `OnUpdate`, `Once`), `Memory`, `StageContext`, and
`StageLibrary`, which resolves an edition's stage names to classes through `stage/stage_registry.toml`. See
[`STAGES.md`](STAGES.md).

- A stage declares `stage_name`, `inputs`, `outputs` and `trigger` on the class (or inherits them), checked when
  it's created. A `Source` (ingress) is given them per instance instead.
- `run(inputs)` returns a `Frame` of its outputs at the inputs' timestamp, and depends only on its inputs, what `__init__` set up, and the stage's
  declared `memory`: that's what makes a run resumable, so setting any other attribute in `run()` raises. Ingress
  is the only stage that does I/O.
- `stage` imports `state`, and the ingress stages import `db.telemetrydb`. Nothing else in `stage` imports `db`.

## `pipeline`

**Owns** turning stages into a running worker: in `pipeline_generator.py`, `PipelinePlan.for_event` makes an
event's stages and the ingress for signals nothing produces, and `PipelinePlan.from_stages` groups them (by their
`StageGraph`) into same-rate `Pipeline`s with their triggered stages; `Scheduler` runs them
through event time (back to back through the past, then in step with an injectable wall clock); `checkpoint.py`
saves and restores what a run needs to resume; `run_log.py` keeps the worker's log with the run (held from startup until the event is claimed);
`output.py` shows progress and reports metrics; `Executor` owns all of it.

**Contract**
- `pipeline/protocols.py` holds the seams: `RunnablePipeline`, `SchedulerObserver`, `FrameWriter`, `BatchWriter`.
  Depend on those wherever a test wants a fake.
- `Executor.from_event(event, engine, ...)` does the production wiring; it takes a fake InfluxDB query and clocks,
  which is how `tests/infrastructure/test_executor.py` runs whole events (stop, crash, resume, live) on SQLite.
- Everything runs on one thread in a fixed order, so the same telemetry gives the same samples, whether processed
  live, afterwards, or resumed partway. Keep it that way: the resume tests compare runs sample for sample.
- `pipeline` never imports `server`.

## `orchestration`

**Owns** the worker's side of the server protocol: `WorkerControl` (what `Executor` drives), its implementations
(`ServerlessWorkerControl`, `OrchestratedWorkerControl`), `OrchestratorClient` (HTTP), and `build_control`, which
picks one.

**The control loop.** `OrchestratedWorkerControl` runs one background thread that does all the talking to the
server; schedulers only check `should_stop()`, an in-memory flag. About every second the thread polls
`/permission` and sends a heartbeat with its status message. A denied poll sets the flag; so does a minute of failed
polls in a row, so a server restart doesn't end a run but a vanished server does. A local stop (SIGTERM from
`docker stop`, or Ctrl-C) sets it too. A stop takes effect between ticks, so the worker always ends on a
checkpoint. Once stopping, heartbeats continue as `stopping` until the worker finishes, so the watchdog can tell
winding down from dead. Separately, the scheduler's tick sends metrics and progress about every second. When the
scheduler loop exits for any reason, `Executor.run()` writes a final checkpoint, waits for the writes to finish,
then calls `complete()` exactly once. A worker that dies without it is caught by the watchdog's heartbeat timeout.

**Contract**
- `WorkerControl` is all `Executor` knows of orchestration, so executor tests use a `FakeControl` with no network.
- `orchestration` imports only `config`.

## `server`

**Owns** the FastAPI process: the authoritative writer of `vehicle`, `event`, `signal`, `worker_run` and
`connection`, Docker container lifecycle, the `WatchdogService` that reconciles runs with their containers (and
removes old ones), and the telemetry query and stream routes. It reads `event_checkpoint` and `run_log`, which
workers write, but never looks inside a checkpoint's `state`, and never validates an event's stage graph: both
belong to the worker's code. Its API reference is `/docs` on a running server.

**Contract**
- Routes parse input, call a function in `server/services/`, and return. Services raise `LookupError` (404),
  `Conflict` (409) or `ValueError` (400), mapped once in `server/main.py`.
- Services take their session, engine or Docker client as arguments, and nothing connects at import time
  (`server/db.py` is lazy), so the services run against SQLite and fake Docker in the default tests.
- Only `server` imports `docker`. It imports `stage` only for `StageLibrary`.

## Across modules

- **Timezone-aware datetimes only**, wherever data crosses a module or reaches the database. SQLite drops time
  zones, so that behavior is tested in `tests/postgres/`.
- **Pass in anything that talks to the outside world** (session, Docker client, HTTP client, clock) as an argument,
  even if production always passes the same one: that's what a test replaces. `Context` is the one exception.
