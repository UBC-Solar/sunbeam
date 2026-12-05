import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import networkx as nx
from data_tools.localization import CanonicalName, InfluxDBLanguageLocalization  # type: ignore

from config.context import Context
from config.events import EventConfig
from db.telemetrydb.reader import InfluxWindowQuery, TelemetryField, TelemetryReader
from pipeline.pipeline import Pipeline, StageLedger
from stage.context import StageContext
from stage.stage import Source, Stage
from stage.stage_library import StageLibrary
from stage.trigger import Every, Once, OnUpdate


logger = logging.getLogger("sunbeam.worker")


class StageGraph:
    """
    A run's stages, by name, with an edge from each signal's producer to each stage that reads it. Sources
    (ingress) come first in its order, then producers before the stages that read them, then by name: the same
    every run.

    :raises ValueError: Two stages produce one signal or share a name, the stages depend on each other in a loop,
        or a triggered stage's trigger doesn't fit its inputs
    """

    def __init__(self, stages: list[Stage]):
        producer_of: dict[CanonicalName, str] = {}
        for stage in stages:
            for signal in stage.outputs:
                if signal in producer_of:
                    raise ValueError(f"Signal {signal!r} is produced by multiple nodes.")
                producer_of[signal] = stage.stage_name

        self._g = nx.DiGraph()
        self.stages: dict[str, Stage] = {}
        for stage in stages:

            # Names are the graph's keys, so a duplicate would silently replace the earlier stage
            if stage.stage_name in self.stages:
                raise ValueError(f"Stage name {stage.stage_name!r} is used by multiple nodes.")

            self.stages[stage.stage_name] = stage
            self._g.add_node(stage.stage_name)

        for stage in stages:
            for signal in stage.inputs:
                producer = producer_of.get(signal)
                if producer is None:
                    continue

                if self._g.has_edge(producer, stage.stage_name):
                    self._g.edges[producer, stage.stage_name]["signals"].add(signal)

                else:
                    self._g.add_edge(producer, stage.stage_name, signals={signal})

        if not nx.is_directed_acyclic_graph(self._g):
            raise ValueError("Node graph is not a DAG")

        self._order = {
            name: index for index, name in enumerate(
                nx.lexicographical_topological_sort(
                    self._g, key=lambda name: (not self.is_source(name), name),
                )
            )
        }

        # The triggered stages (neither Every nor a Once with no inputs), and the inputs whose updates run each
        self.watched = {
            name: self._watched_signals(stage) for name, stage in self.stages.items()
            if not isinstance(stage.trigger, Every) and not (isinstance(stage.trigger, Once) and not stage.inputs)
        }

    @property
    def external_inputs(self) -> list[CanonicalName]:
        """ Every input no stage produces, which ingress must fetch. """
        inputs = {signal for stage in self.stages.values() for signal in stage.inputs}
        outputs = {signal for stage in self.stages.values() for signal in stage.outputs}
        return sorted(inputs - outputs)

    def is_source(self, name: str) -> bool:
        return isinstance(self.stages[name], Source)

    def in_order(self, names: Iterable[str]) -> list[Stage]:
        return [self.stages[name] for name in sorted(names, key=self._order.__getitem__)]

    def first(self, names: Iterable[str]) -> int:
        """ Where the earliest of ``names`` comes in the order. """
        return min(self._order[name] for name in names)

    def same_rate_groups(self, names: list[str]) -> list[tuple[list[str], Every]]:
        """
        Partition the scheduled stages ``names`` into groups of one rate: the connected components once every
        edge between stages of different rates is dropped.
        """
        same_rate = nx.Graph()
        same_rate.add_nodes_from(names)
        same_rate.add_edges_from(
            (u, v) for u, v in self._g.subgraph(names).edges if self.stages[u].trigger == self.stages[v].trigger
        )
        groups = []
        for component in nx.connected_components(same_rate):
            trigger = self.stages[next(iter(component))].trigger
            assert isinstance(trigger, Every)
            groups.append((sorted(component), trigger))
        return groups

    def triggered_by(self, members: list[str]) -> set[str]:
        """ The triggered stages that ``members``' outputs can set off, directly or through other triggered stages. """
        triggered: set[str] = set()
        frontier = list(members)
        while frontier:
            producer = frontier.pop()
            for consumer in self._g.successors(producer):
                if (consumer in self.watched and consumer not in triggered
                        and self._g.edges[producer, consumer]["signals"] & self.watched[consumer]):
                    triggered.add(consumer)
                    frontier.append(consumer)
        return triggered

    @staticmethod
    def _watched_signals(stage: Stage) -> frozenset:
        if isinstance(stage.trigger, OnUpdate) and stage.trigger.signals:
            unknown = [str(signal) for signal in stage.trigger.signals if signal not in stage.inputs]
            if unknown:
                raise ValueError(f"Stage {stage.stage_name!r} is triggered by {unknown}, which aren't among its inputs.")
            return frozenset(stage.trigger.signals)
        if not stage.inputs:
            raise ValueError(f"Stage {stage.stage_name!r} is triggered by its inputs, but has none.")
        return frozenset(stage.inputs)


@dataclass
class PipelinePlan:
    """ Everything a run executes. """
    # Scheduled pipelines, in the order those due at the same instant run: ingress first, then producers before
    # the stages that read them
    pipelines: list[Pipeline]

    # Once stages with no inputs, which run a single time before anything is scheduled; None if there are none
    startup: Pipeline | None = None

    ledger: StageLedger = field(default_factory=StageLedger)

    # How far behind the wall clock a live run must stay for the ingress to see its data (see Ingress.live_delay_s)
    live_delay_s: float = 0.0

    @property
    def stages(self) -> list[Stage]:
        """ Every stage, once each. """
        seen: dict[str, Stage] = {}
        for pipeline in ([self.startup] if self.startup else []) + self.pipelines:
            for stage in pipeline.stages:
                seen.setdefault(stage.stage_name, stage)
        return list(seen.values())

    @classmethod
    def for_event(
            cls,
            event: EventConfig,
            *,
            read_from: datetime,
            is_live: Callable[[], bool] = lambda: False,
            should_stop: Callable[[], bool] = lambda: False,
            query=None,
            now: Callable[[], datetime] | None = None,
    ) -> "PipelinePlan":
        """
        The plan for an event: its stages (``event.stages``, from its edition's stage library), each with its own
        StageContext, and the ingress stages that fetch from InfluxDB the telemetry they read and nothing else
        produces, grouped into pipelines (see from_stages).

        :param event: The event's configuration (its database row); its name, dates, edition and stages are used
        :param read_from: Where the run starts reading telemetry: the event's start, or where a resumed run left off
        :param is_live: Whether the run has caught up with the wall clock, for StageContext.live
        :param should_stop: Whether the run has been asked to stop, so ingress waiting on telemetry can give up early
        :param query: Replaces the InfluxDB query (see db.telemetrydb.reader.WindowQuery), for tests
        :param now: Replaces the wall clock the ingress reader waits on, for tests
        :raises ValueError: A stage isn't in the edition, or the stages don't make a valid plan
        """
        library = StageLibrary(event.pipeline_edition)
        context = StageContext(
            event_name=event.name, event_start=event.starts_at, event_end=event.ends_at, is_live=is_live,
        )
        stages = [stage(context.copy()) for stage in library.get_stages_by_names(event.stages)]
        logger.info("Loaded %d stages for event %r: %s", len(stages), event.name, event.stages)

        factory = InfluxIngressFactory(library, context, start=read_from, should_stop=should_stop, query=query, now=now)
        ingress = factory.make_ingress(StageGraph(stages).external_inputs)
        plan = cls.from_stages([*ingress, *stages])
        plan.live_delay_s = factory.live_delay_s
        return plan

    @classmethod
    def from_stages(cls, stages: list[Stage]) -> "PipelinePlan":
        """
        Group the stages into pipelines. Scheduled (``Every``) stages of one rate that depend on each other share a
        pipeline, sources (ingress) and the rest separately; each is named by its rate ("10 Hz", then "10 Hz #2" for
        another at that rate, with "Ingress " in front for ingress). A triggered stage joins every pipeline that can
        set it off. Once stages with no inputs make up the startup pipeline.

        :raises ValueError: The stages don't make a valid graph (see StageGraph), or a triggered stage could never run
        """
        graph = StageGraph(stages)
        scheduled = [name for name, stage in graph.stages.items() if isinstance(stage.trigger, Every)]
        startup = [
            name for name, stage in graph.stages.items()
            if name not in scheduled and name not in graph.watched
        ]

        groups = [
            (is_source, trigger, members)
            for is_source in (True, False)
            for members, trigger in graph.same_rate_groups([n for n in scheduled if graph.is_source(n) == is_source])
        ]
        # Ingress first, then fastest first, then by stage names, so a run always names its pipelines the same way
        groups.sort(key=lambda group: (not group[0], -group[1].hz, group[2]))

        ledger = StageLedger()
        pipelines = []
        reachable: set[str] = set()
        seen_per_rate: dict[tuple[bool, float], int] = {}
        for is_source, trigger, members in groups:
            triggered = graph.triggered_by(members)
            reachable |= triggered

            count = seen_per_rate[is_source, trigger.hz] = seen_per_rate.get((is_source, trigger.hz), 0) + 1
            name = f"{'Ingress ' if is_source else ''}{trigger.hz:g} Hz" + (f" #{count}" if count > 1 else "")
            pipelines.append(Pipeline(
                graph.in_order([*members, *triggered]), trigger, name=name,
                watched={stage: graph.watched[stage] for stage in triggered}, ledger=ledger,
            ))

        never = sorted(set(graph.watched) - reachable)
        if never:
            raise ValueError(
                f"Stage(s) {never} would never run: nothing on a schedule produces the signals that trigger them."
            )

        # Those due at the same instant run ingress first, then in dependency order
        pipelines.sort(key=lambda pipeline: graph.first(pipeline.stage_names))
        startup_pipeline = Pipeline(graph.in_order(startup), None, name="Startup", ledger=ledger) if startup else None
        return cls(pipelines, startup_pipeline, ledger)


class InfluxIngressFactory:
    """ Builds the ingress stages that provide the signals no other stage produces: one ``Ingress`` stage per signal frequency, all reading through one TelemetryReader (one query a fetch). """

    def __init__(
            self,
            stage_library: StageLibrary,
            context: StageContext,
            *,
            start: datetime,
            should_stop=lambda: False,
            query=None,
            now=None,
    ):
        """
        :param context: The run's context; each stage gets its own copy
        :param start: Where the run starts reading telemetry from
        :param query: Replaces the InfluxDB query (see db.telemetrydb.reader.WindowQuery), for tests
        """
        self._ingress_stage = stage_library.get_stage_by_name("Ingress")
        self._context = context
        self._start = start
        self._should_stop = should_stop
        self._query = query
        self._now = now
        self.live_delay_s: float = getattr(self._ingress_stage, "live_delay_s", 0.0)

    def make_ingress(self, signals: list[CanonicalName]) -> list[Stage]:
        if not signals:
            return []

        assert self._context.event_start is not None, "ingress needs the event's date to find its signals"
        event_date = self._context.event_start.date()

        query = self._query
        if query is None:
            fields = []
            for signal in signals:
                field_name, measurement, _, _ = InfluxDBLanguageLocalization.localize(signal, event_date)
                fields.append(TelemetryField(signal=signal, field=field_name, measurement=measurement or None))

            telemetry_db = Context().telemetry_db
            query = InfluxWindowQuery(
                fields,
                url=telemetry_db.database_url,
                organization=telemetry_db.organization,
                bucket=telemetry_db.bucket,
                token=telemetry_db.token,
            )

        # One ingress stage per frequency the signals are logged at
        bins: dict[float, list[CanonicalName]] = {}
        for signal in signals:
            _, _, _, frequency = InfluxDBLanguageLocalization.localize(signal, event_date)
            bins.setdefault(frequency, []).append(signal)

        reader_kwargs = {} if self._now is None else {"now": self._now}
        reader = TelemetryReader(
            signals, query,
            # The slowest signals' first tick looks back a whole period
            start=self._start - timedelta(seconds=1 / min(bins)),
            live_delay_s=self.live_delay_s, should_stop=self._should_stop,
            **reader_kwargs,
        )

        # Every edition's Ingress takes these (see stage/v3_0/ingress.py), which the Stage base class doesn't
        make_stage: Callable[..., Stage] = self._ingress_stage
        return [
            make_stage(self._context.copy(), output_signals=binned_signals, frequency=frequency, reader=reader)
            for frequency, binned_signals in sorted(bins.items())
        ]
