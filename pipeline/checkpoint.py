from pipeline.pipeline_generator import PipelinePlan
from state.state import State


class ResumeError(RuntimeError):
    """ The event's last checkpoint was made by a different set of stages, so a pipeline can't be restored from it. """


class CheckpointState:
    FORMAT = 1

    def __init__(self, pipeline_edition: str, plan: PipelinePlan, state: State):
        self._pipeline_edition = pipeline_edition
        self._plan = plan
        self._state = state

    @property
    def fingerprint(self) -> dict:
        """
        A description of what the saved state depends on, and what each
        stage requires in its memory.

        This is used to determine if two snapshots are "compatible" and if
        a pipeline can be restored from a given snapshot.
        """
        return {
            "format": self.FORMAT,
            "pipeline_edition": self._pipeline_edition,
            "stages": {stage.stage_name: stage.memory.fields for stage in self._plan.stages},
        }

    def snapshot(self) -> dict:
        """
        Create a snapshot of the pipeline's internal state, captured by each stage's `memory` attribute, encoded
        as a dictionary.

        :raises TypeError: A stage's memory holds something that can't be stored
        """
        memory = {}
        for stage in self._plan.stages:
            try:
                memory[stage.stage_name] = stage.memory.snapshot()
            except TypeError as exc:
                raise TypeError(f"Stage {stage.stage_name!r}: {exc}") from None

        return {
            "fingerprint": self.fingerprint,
            "signals": self._state.snapshot(),
            "memory": memory,
            "once_done": sorted(self._plan.ledger.once_done),
        }

    def restore(self, saved: dict) -> None:
        """
        Put the stages and the signal values back as the checkpoint left them.

        :raises ResumeError: The checkpoint doesn't fit these stages
        """
        found = saved.get("fingerprint", {})
        if found != self.fingerprint:
            raise ResumeError(
                f"The event's checkpoint doesn't match its stages now ({self._difference(found)}), so the run can't "
                f"resume from it. Launch with reprocess to start the event over."
            )

        self._state.restore(saved["signals"])
        for stage in self._plan.stages:
            stage.memory.restore(saved["memory"][stage.stage_name])
        self._plan.ledger.once_done = set(saved.get("once_done", []))

    def _difference(self, found: dict) -> str:
        """
        Describe how a saved fingerprint differs from this run's, for the error.

        Used to construct a hopefully helpful error message when fingerprints differ.
        """
        expected = self.fingerprint
        if found.get("format") != expected["format"]:
            return f"checkpoint format {found.get('format')}, now {expected['format']}"
        if found.get("pipeline_edition") != expected["pipeline_edition"]:
            return f"edition {found.get('pipeline_edition')}, now {expected['pipeline_edition']}"

        old, new = found.get("stages", {}), expected["stages"]
        parts = []
        if set(new) - set(old):
            parts.append(f"added {sorted(set(new) - set(old))}")
        if set(old) - set(new):
            parts.append(f"removed {sorted(set(old) - set(new))}")
        changed = sorted(name for name in set(old) & set(new) if old[name] != new[name])
        if changed:
            parts.append(f"memory changed in {changed}")
        return "; ".join(parts) or "stages differ"
