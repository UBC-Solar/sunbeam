# Stages

A **stage** is one computation step in a Sunbeam pipeline: it declares the
signals it needs, the signals it produces, and when it runs, and
implements a function from one to the other. Stages are the unit
everyone actually writes when adding a new derived quantity — this document
covers the contract, how stages become a running pipeline, and the checklist
for adding a new one.

For how stages fit into the rest of the codebase, see
[`CONTRACTS.md`](CONTRACTS.md#stage). For how to *run* a pipeline made of
stages, see [`USAGE.md`](USAGE.md).

## The `Stage` contract

Every stage subclasses `stage.stage.Stage` (`stage/stage.py`) and declares four things on the class:

```python
from data_tools.localization import CanonicalName

from stage.stage import Stage
from stage.trigger import Every
from state.frame import Frame, FrameView


class PackPower(Stage):
    stage_name = "PackPower"
    inputs = [CanonicalName.PackVoltage, CanonicalName.PackCurrent]
    outputs = [CanonicalName.PackPower]
    trigger = Every(hz=5)

    def run(self, inputs: FrameView) -> Frame:
        pack_voltage = inputs.read(CanonicalName.PackVoltage)
        pack_current = inputs.read(CanonicalName.PackCurrent)

        return Frame(inputs.timestamp, {CanonicalName.PackPower: pack_voltage * pack_current})
```

- **`stage_name`**: unique within a pipeline edition. It's the node name in the dependency graph, and what the
  worker's timing, the dashboard and the logs call the stage.
- **`inputs`** / **`outputs`**: the signals it reads and writes, which is what wires stages together (see
  [Pipeline construction](#pipeline-construction)).
- **`trigger`**: when it runs (see [Triggers](#triggers)).
- **`run(self, inputs) -> Frame`**: the computation, a frame in and a frame out. Read with `inputs.read(signal)`;
  `inputs.timestamp` is the event time of the tick. Return a `Frame` at that same timestamp with a value for
  **every** declared output: `Frame(inputs.timestamp, {...})`, or for one built in steps, `Frame.from_view(inputs)`
  then `frame.write(signal, value)`.

`Stage.__init_subclass__` checks these when the class is defined, so a stage missing one fails at import rather
than partway through a run. A subclass inherits them, so an edition can subclass another edition's stage and
change only what differs.

### No value: NaN

"No value" is `math.nan`, in both directions. It's a valid float, so it flows through arithmetic and through every
stage without special types or checks in the framework.

- **Inputs can be NaN.** Ingress gives a signal NaN on any tick whose period had no telemetry point (see
  [Ingress](#ingress)), or the stage producing it had no value. Real telemetry has many such ticks:
  points don't land exactly on the signal's period, and the car's logging has gaps.
- **Deciding what NaN means is the stage's job.** For a stateless stage NaN usually just carries through
  (`voltage * current` is NaN if either is), which is the right answer: no value this tick. A stage that
  accumulates (an integral, a filter, a "first value" it remembers) must check with `math.isnan`, or one missing
  value poisons everything after it. `stage/v3_0/integrated_pack_power.py` bridges short gaps and keeps its total
  over long ones; `energy_from_integrated_power.py` waits for its first real value before remembering it.
- **Return NaN for an output that has no value** this time (a GPS position off the track, say):

  ```python
  return Frame(inputs.timestamp, {CanonicalName.LatitudeFiltered: math.nan, CanonicalName.LongitudeFiltered: math.nan})
  ```

  Returning `None` for an output, or leaving one out of the frame, is an error: both are almost always mistakes.
- **NaN is stored.** Every output is written at every tick its stage runs, NaN included, so whoever reads the
  database can tell "no value at this instant" (a NaN sample) from "never processed" (no sample). The data API
  and stream send NaN as `null`, since JSON has no NaN.
- **Infinity is an error**, in an output or in `context.emit`: it's almost always a division by zero that should
  have been a NaN (see `stage/v3_0/efficiency.py`, which has no value while the car is stopped).

A stage only skips a tick when an input has never been produced at all, which happens only at the very start of a
run, before that input's producer has first run.

### Triggers

| Trigger | The stage runs |
|---|---|
| `Every(hz=5)` | On a fixed schedule: five times per second of event time. |
| `OnUpdate(SignalA, SignalB)` | Whenever another stage writes one of those inputs, straight after that stage and at the same timestamp. `OnUpdate()` watches every input. |
| `Once()` | A single time: the first time all its inputs have values, or at the very start if it has none. |

An `OnUpdate` stage keeps its last outputs between runs (a "last lap's energy" stays readable), where an `Every`
stage that can't run leaves its outputs without a value. A stage reads only the *latest* value of each input:
there is no history to read yet, so a stage that needs one (a lap's worth of samples) has to accumulate it in its
memory.

### Memory: what a stage remembers

`run()` should depend only on its inputs, what `__init__` set up, and the stage's **memory**. Anything that
changes from one run to the next is declared on the class, with its starting value:

```python
from stage.memory import Memory

class IntegratedPackPower(Stage):
    ...
    memory = Memory(total_energy=0.0, last_timestamp=None)

    def run(self, inputs: FrameView) -> Frame:
        ...
        self.memory.total_energy += pack_power * dt / SECONDS_PER_HOUR
        self.memory.last_timestamp = inputs.timestamp
        return Frame(inputs.timestamp, {CanonicalName.IntegratedPackPower: self.memory.total_energy})
```

This is what lets a worker be stopped (or die) and another carry on from where it was: every ten seconds the
worker saves each stage's memory in the event's checkpoint, and a resumed worker gets it back. So:

- **Memory is the only place for changing state.** Setting `self.anything` inside `run()` raises, because a
  resumed worker would silently start without it. Set configuration (lookup tables, track bounds) in `__init__`;
  it's rebuilt every time.
- **Values must be plain**: numbers, strings, booleans, `None`, datetimes, and lists or dicts of those. Assigning
  to a field that wasn't declared raises.
- **Changing a stage's fields invalidates the event's checkpoint.** A worker refuses to resume with different
  stages or memory fields, and says to reprocess the event.

### Context: logging and debugging

Every stage has `self.context` (`stage/context.py`). A stage that overrides `__init__` takes it and passes it on:

```python
def __init__(self, context: StageContext | None = None):
    super().__init__(context)
    track = load_track(self.context.event_name)
```

| | |
|---|---|
| `context.event_name`, `event_start`, `event_end` | The event being processed (`None` in a bare unit test). |
| `context.now` | The event time of the current `run()`. |
| `context.live` | Whether the worker has caught up with the wall clock, rather than working through older telemetry. |
| `context.log` | A logger for the stage, stamped with the event time. It's stored with the run (the `run_log` table, along with the rest of the worker's log) and shown in the worker's drawer on the dashboard, where it outlives the container; INFO and above also go to the worker's output. DEBUG is yours: it's shown with the console's DBG toggle. Logging doesn't affect the worker's health badge; see `health()` below. |
| `context.emit(name, value)` | Records a number alongside the stage's outputs: an intermediate value, a residual, which branch was taken. It's stored as a signal named `<stage>.<name>` (source `debug`), so it can be queried, plotted and streamed like any other, but no stage can read it. |

### Health

A stage reports what's wrong *right now* by overriding `health()`, which returns `HealthIssue(subject, problem,
since)`s (`stage/stage.py`). The worker asks every stage between ticks, about once a second, and the dashboard
shows the issues on the worker's health badge while it runs: "PackVoltage: no data", "No data (9)" for several
with the same problem, with the list a click away. An issue is there for as long as the stage returns it and gone
once it doesn't, which is the difference from a warning in the log: a log line records that something happened,
and stays after it stops mattering.

```python
def health(self):
    if self.memory.saturated_since is not None:
        return [HealthIssue("MotorCurrent", "Saturated", self.memory.saturated_since)]
    return []
```

Work it out from `memory`, so a resumed worker knows it too, and keep it cheap. Keep `problem` short and shared
between issues of the same kind, so they group. Something bad enough that the outputs can't be trusted isn't a
health issue: raise, and the run stops (below).

### When a stage fails

A stage whose `run()` raises, or returns something other than a `Frame` of its declared outputs at its inputs'
timestamp (one missing, `None`, infinity, a different timestamp), **stops the run**. An unhandled error is a bug, and carrying on past it would store data nobody has
checked; a failed run is the prompt for a developer to look. The worker fails with `Stage <name> failed at <event
time>: <error>`, the traceback goes to its log and to the run's log on the dashboard, and everything up to the
failing tick is written.

The event's last checkpoint (from at most ten seconds before) stays, so once the stage is fixed, relaunching
resumes from there; if the fix changed the stage's `memory` fields, reprocess instead. A stage that expects some
inputs to be bad should handle them in `run()` and return NaN, so the decision is in the code where it can be
read.

### Ingress

`Ingress` (`stage/v3_0/ingress.py`; each edition registers its own) is a `Source`: a stage with no inputs that
brings values in from outside, and the only kind that does I/O. You don't list it for an event; the pipeline
generator makes one per signal frequency for whatever signals no stage produces, which is why its name, outputs
and trigger are given to each instance rather than declared on the class.

- Each tick takes every signal's **latest point from the period just ended** (for a 10 Hz signal, the previous
  0.1 s) and gives it the tick's timestamp.
- All of an event's ingress stages read through one `TelemetryReader` (`db/telemetrydb/reader.py`), which asks
  InfluxDB for "everything since the last fetch": ten minutes per query while catching up, only what has just
  arrived when live. A query that fails is retried (for up to five minutes) rather than counted as missing data;
  one InfluxDB rejects outright (a bad token) fails at once.
- A live worker runs `live_delay_s` (1 s) behind the wall clock, so points have reached InfluxDB before their
  period is read. A point that arrives later than that is missed.
- **Missing data.** A signal with no point in a period is NaN for that tick. Ingress doesn't hold the previous
  value or interpolate; the stages decide (see [No value](#no-value-nan)). A gap longer than `report_gap_s` (10 s)
  is a "No data" [health issue](#health) until data comes back, and is logged when it starts and ends (signals
  whose gaps start or end together on one line): as a warning when live, where it means the telemetry source has
  stopped delivering, and otherwise as info. Missing data never fails the worker; InfluxDB
  being unreachable does, after the retries above.

## Pipeline construction

`PipelinePlan.for_event` in `pipeline/pipeline_generator.py` does this; you never wire a pipeline by hand.

1. **Find every signal no stage produces** and make the ingress stages for them, binned by frequency (from
   `data_tools`'s localization tables for the event's date).
2. **Build the dependency graph**: one node per stage, an edge from each signal's producer to each consumer. Two
   stages producing the same signal, two with the same name, and a cycle are all errors.
3. **Group the scheduled (`Every`) stages by rate**: stages of one rate that depend on each other share a
   `Pipeline`, ingress and compute stages separately. They're named by rate: `Ingress 10 Hz`, `5 Hz`, `5 Hz #2`.
4. **Attach triggered stages** (`OnUpdate`, and `Once` with inputs) to every pipeline whose stages can set them
   off. One that nothing scheduled could ever trigger is an error. `Once` stages with no inputs run a single time
   before anything is scheduled.
5. Each pipeline runs its stages in **dependency order**, and pipelines due at the same instant run ingress first,
   then producers before the stages that read them. It's all on one thread, so a run is deterministic: the same
   telemetry always gives the same samples.

This runs in the **worker**, on the worker's code, since that may be newer than the server's (a git ref). A set of
stages that doesn't make a valid graph fails the run before it touches the event, saying why.

### Cross-rate dependencies

If a 10 Hz stage reads a signal a 2 Hz stage produces, it reads whatever the 2 Hz stage last wrote: `State` holds
the latest value of every signal, so the fast stage sees each slow value five times. If a stage should run only
when the slow signal changes, give it `trigger = OnUpdate(TheSlowSignal)` instead of a rate.

## How a run moves through time

There is one way of running (`pipeline/scheduler.py`, `pipeline/executor.py`). Ticks are laid out on a fixed grid
from the event's start. Those already in the past run back to back, hundreds of times faster than realtime; once
the next tick is in the future the worker waits for it, and the run is live. So a past event, a live one, and a
worker started late or resumed after a failure are the same thing at different distances from the wall clock, and
produce the same samples.

A run ends at the event's end; an event with no end runs until stopped. Every ten seconds, and when it stops, the
worker writes a **checkpoint** (how far it got, every signal's value, each stage's memory) in the same
transaction as the samples it covers. The next run of the event resumes from it unless launched with
**reprocess**, which starts from the event's beginning and replaces its samples as it goes. Nothing restarts a
failed worker automatically: look at why it failed, then launch it again.

## Pipeline Editions and `stage_registry.toml`

A **pipeline edition** (`v3_0`, `v4_0`, ...) is a complete set of stage
implementations for one era of the car's telemetry. When the telemetry changes
enough that old stage logic would misread new data (or the reverse), cut a new
edition rather than branching inside a stage. An event keeps its
`pipeline_edition`, so reprocessing `FSGP_2024_Day_1` always runs `v3_0`'s stages,
however many editions come after.

`stage/stage_registry.toml` is the map from `(edition, stage_name)` to the
Python class that implements it:

```toml
[v3_0]
name = "Brightside 2024"

[v3_0.Array]
module = "stage.v3_0.array"
class = "Array"

[v3_0.Ingress]
module = "stage.v3_0.ingress"
class = "Ingress"
```

`StageLibrary(pipeline_edition)` (`stage/stage_library.py`) reads this file
and resolves `get_stage_by_name("Array")` to the `Array` class via
`importlib.import_module`. An event's `pipeline_edition` (chosen when
it's created) selects which top-level table
(`[v3_0]`/`[v4_0]`/...) is used.

### Directory Convention

Each edition's stage implementations live in `stage/<edition>/`, e.g.
`stage/v3_0/array.py`, `stage/v3_0/motor_power.py`. There's no code-level
requirement that the directory name match the registry key — it's a
convention, not enforced — but there is no reason to break it.

### Reusing a stage from another edition

Most stages carry over unchanged from one edition to the next. Don't copy
the file; either:

- **Reuse it as is**, with `from` in place of `module`/`class`. The edition
  then runs exactly that edition's class:
  ```toml
  [v4_0.Efficiency]
  from = "v3_0"
  ```
- **Subclass it** when only a little changes, and override just that. A
  stage inherits `stage_name`, `inputs`, `outputs`, `trigger` and `memory` from
  its parent:
  ```python
  from stage.v3_0 import pack_power

  class PackPower(pack_power.PackPower):
      trigger = Every(hz=10)
  ```

Either way the stage's code, and its imports, come from the other edition,
so whatever it needs must also be installed in this edition's worker image
(its extra). Once the original would have to change in a way that doesn't
suit both editions, give the new edition its own copy.

## Adding A New Stage

1. **Write the class** in `stage/<edition>/your_stage.py`, following the
   contract above. Look at an existing stage of similar shape first —
   `stage/v3_0/array.py` for a stateless one, `stage/v3_0/
   integrated_pack_power.py` for one that remembers things between runs
   (`memory`), `stage/v3_0/latitude_longitude.py` for one that loads
   per-event config in `__init__` and sometimes has no value to give.
2. **Register it** in `stage_registry.toml` under the right edition:
   ```toml
   [v3_0.YourStage]
   module = "stage.v3_0.your_stage"
   class = "YourStage"
   ```
   Skip this and `StageLibrary.get_stage_by_name` raises `ValueError:
   Stage 'YourStage' not found.` the moment an event tries to use it.
3. **Add it to the event(s) that should run it**: tick it in the event's
   dialog on the dashboard (click the event's row). A stage not listed for an
   event never runs for it. To try a stage before the server has it, push it
   to a branch, type its name into **Add stage** in the event's dialog, and
   launch the event from that branch (see
   [`USAGE.md`](USAGE.md#building-workers-from-git)). If the code the worker
   runs doesn't have the stage, the worker fails before touching the event,
   and the run's failure names the missing stage and what is registered.
4. **If it depends on a new third-party package**, add that package to the
   pipeline edition's `[project.optional-dependencies]` extra in
   `pyproject.toml` (e.g. `v3_0 = [...]`), *not* to `executor` or `server`.
   This is the reason editions are separate `uv` extras at all — see
   [`USAGE.md`](USAGE.md#dependencies) for the full
   rationale. If your stage needs nothing new, skip this step.
5. **Write tests** under `tests/<edition>/test_your_stage.py`, following
   the existing pattern: a `conftest.py` fixture constructing the stage,
   then `stage.run(make_frame_view({...}))` assertions. These are pure
   unit tests — no database, no pipeline machinery, just a `FrameView` in
   and a `Frame` out (read it with `.read(signal)`). See `tests/v3_0/test_array.py` for the shape.
6. **Run the checks**: `uv run ruff check .`, `uv run mypy .`,
   `uv run pytest`. See the [README](../README.md#development) for the
   full command set.
7. **If you're changing an existing stage's inputs/outputs**, remember
   that changes to `outputs` also change what ingress needs to supply if
   nothing else produces the old output's downstream consumers — the
   generator handles this automatically, but run the worker locally with
   `--serverless` and check the startup log line (`Executor got N
   pipeline(s): {...}`, which lists each pipeline's stages in order) if a
   pipeline's shape looks unexpected. Changing a stage's inputs, outputs or
   memory also means the events that ran it must be reprocessed: their
   checkpoints no longer fit.

## Adding A Pipeline Edition

Editions are named `v<major>_<minor>`: the major number is the car (Brightside,
the third, is `v3`), and the minor a revision of its telemetry. Brightside's
2024 telemetry is `v3_0`; new sensors in 2025 made `v3_1`. For a new `v6_7`:

1. Put its stages in `stage/v6_7/`.
2. Register them under `[v6_7]` in `stage/stage_registry.toml`, including
   `Ingress`. Stages that don't change can
   [come from an earlier edition](#reusing-a-stage-from-another-edition).
3. Add a `v6_7` extra to `[project.optional-dependencies]` in
   `pyproject.toml` with what its stages need, and add it to the
   `[tool.uv].conflicts` group so only one edition is installed at a time.
   The server builds its worker image (`sunbeam-worker:v6_7`) when it next
   starts.

### A note on `CanonicalName`

Signal identifiers (`CanonicalName.VehicleSpeed`, etc.) come from the
`ubc-solar-data-tools` package (`data_tools.localization`), not from
Sunbeam itself. If a signal you need doesn't have a `CanonicalName` member
yet, that's a `data-tools` change, not a Sunbeam one — this repo only
consumes the enum and the localization tables that map a `CanonicalName` +
date to a physical field name, source, unit, and frequency in InfluxDB.
