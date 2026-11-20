import math
from datetime import datetime
from numbers import Integral, Real
from typing import Any


class CheckpointCodec:
    """
    Turns values into JSON and back, for checkpoints.
    """

    TAG = "__sunbeam__"

    @classmethod
    def encode(cls, value: Any) -> Any:
        """
        JSON has no datetime and no NaN or infinity (Postgres rejects them), so those are tagged; everything else must
        already be plain.

        :raises TypeError: The value (or something inside it) can't be stored in a checkpoint
        """
        if value is None or isinstance(value, (bool, str)):
            return value
        if isinstance(value, datetime):
            return {cls.TAG: "datetime", "value": value.isoformat()}
        if isinstance(value, Integral):
            return int(value)
        if isinstance(value, Real):  # includes numpy floats
            number = float(value)
            return number if math.isfinite(number) else {cls.TAG: "float", "value": repr(number)}
        if isinstance(value, (list, tuple)):
            return [cls.encode(item) for item in value]
        if isinstance(value, dict):
            if not all(isinstance(key, str) for key in value):
                raise TypeError("dict keys must be strings")
            return {key: cls.encode(item) for key, item in value.items()}
        raise TypeError(
            f"{type(value).__name__} can't be stored in a checkpoint: use numbers, strings, booleans, None, "
            f"datetimes, and lists or dicts of those"
        )

    @classmethod
    def decode(cls, value: Any) -> Any:
        if isinstance(value, list):
            return [cls.decode(item) for item in value]
        if isinstance(value, dict):
            if value.get(cls.TAG) == "datetime":
                return datetime.fromisoformat(value["value"])
            if value.get(cls.TAG) == "float":
                return float(value["value"])
            return {key: cls.decode(item) for key, item in value.items()}
        return value
