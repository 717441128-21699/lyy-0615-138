from __future__ import annotations
from dataclasses import dataclass, field
from typing import Dict, List, Tuple, Optional, Union
import struct
import time


@dataclass(frozen=True)
class Label:
    name: str
    value: str

    def __repr__(self):
        return f"{self.name}={self.value}"


@dataclass(frozen=True)
class Labels:
    labels: Tuple[Label, ...]

    def __post_init__(self):
        sorted_labels = tuple(sorted(self.labels, key=lambda l: (l.name, l.value)))
        object.__setattr__(self, 'labels', sorted_labels)

    @classmethod
    def from_dict(cls, d: Dict[str, str]) -> 'Labels':
        return cls(tuple(Label(k, v) for k, v in d.items()))

    def to_dict(self) -> Dict[str, str]:
        return {l.name: l.value for l in self.labels}

    def __hash__(self):
        return hash(self.labels)

    def __repr__(self):
        return "{" + ", ".join(repr(l) for l in self.labels) + "}"

    def get(self, name: str) -> Optional[str]:
        for label in self.labels:
            if label.name == name:
                return label.value
        return None


@dataclass
class DataPoint:
    timestamp: int
    value: float

    def __repr__(self):
        return f"DataPoint(ts={self.timestamp}, val={self.value})"


@dataclass
class TimeSeriesID:
    metric: str
    labels: Labels

    def __hash__(self):
        return hash((self.metric, self.labels))

    def __eq__(self, other):
        if not isinstance(other, TimeSeriesID):
            return False
        return self.metric == other.metric and self.labels == other.labels

    def __repr__(self):
        return f"{self.metric}{self.labels}"


@dataclass
class ChunkMeta:
    series_id: TimeSeriesID
    start_time: int
    end_time: int
    num_points: int
    chunk_index: int

    def contains(self, ts: int) -> bool:
        return self.start_time <= ts <= self.end_time

    def overlaps(self, start: int, end: int) -> bool:
        return self.start_time <= end and self.end_time >= start
