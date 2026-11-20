from copy import deepcopy
from typing import Any


from state.codec import CheckpointCodec


class Memory:
    """
    Everything a stage remembers from one run() to the next, declared on the class with its starting values:

        class IntegratedPackPower(Stage):
            memory = Memory(total_energy=0.0, last_timestamp=None)

            def run(self, inputs):
                self.memory.total_energy += ...

    Each instance gets its own copy. A worker saves it in the event's checkpoint every few seconds, and a worker
    resuming the event gets it back, so the stage carries on as if nothing had happened. That's why this is the
    only place a stage may keep changing values (Stage refuses to set other attributes after __init__), and why
    values must be plain: numbers, strings, booleans, None, datetimes, and lists or dicts of those.

    Changing a stage's fields makes older checkpoints unusable for it: the event must then be reprocessed.
    """

    def __init__(self, **defaults: Any):
        for name, value in defaults.items():
            try:
                CheckpointCodec.encode(value)
            except TypeError as exc:
                raise TypeError(f"Memory field {name!r}: {exc}") from None

        object.__setattr__(self, "_values", dict(defaults))

    @property
    def fields(self) -> list[str]:
        return sorted(self._values)

    def fresh(self) -> "Memory":
        """ A copy with the same (current) values, for a new stage instance. """
        return Memory(**deepcopy(self._values))

    def __getattr__(self, name: str) -> Any:
        try:
            return self._values[name]
        except KeyError:
            raise AttributeError(f"Memory has no field {name!r}; declared: {self.fields}") from None

    def __setattr__(self, name: str, value: Any) -> None:
        if name not in self._values:
            raise AttributeError(f"Memory has no field {name!r}; declare it in Memory(...) on the stage's class")
        self._values[name] = value

    def snapshot(self) -> dict:
        """
        Save the state of this stage (via the `memory` attribute) as a JSON-encoded dictionary.

        :raises TypeError: A field holds something that can't be stored in a checkpoint
        """
        out = {}
        for name, value in self._values.items():
            try:
                out[name] = CheckpointCodec.encode(value)
            except TypeError as exc:
                raise TypeError(f"Memory field {name!r}: {exc}") from None
        return out

    def restore(self, snapshot: dict) -> None:
        """
        Restore a stage's explicit state (via the `memory` attribute) from
        a snapshot.

        :raises ValueError: The snapshot's fields aren't this memory's.
        """
        if sorted(snapshot) != self.fields:
            raise ValueError(f"checkpoint has fields {sorted(snapshot)}, the stage now declares {self.fields}")

        for name, value in snapshot.items():
            self._values[name] = CheckpointCodec.decode(value)

    def __repr__(self) -> str:
        return f"Memory({', '.join(f'{name}={value!r}' for name, value in self._values.items())})"
