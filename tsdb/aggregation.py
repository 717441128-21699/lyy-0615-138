from __future__ import annotations
from dataclasses import dataclass, field
from typing import Dict, List, Tuple, Optional, Callable
import math

from .chunk_store import Chunk, ChunkedSeries, delta_encode_timestamps, delta_decode_timestamps, xor_encode_values, xor_decode_values


AGGREGATION_SUM = 'sum'
AGGREGATION_AVG = 'avg'
AGGREGATION_MIN = 'min'
AGGREGATION_MAX = 'max'
AGGREGATION_COUNT = 'count'

DEFAULT_GRANULARITIES_MS = [
    1 * 60 * 1000,         # 1分钟
    5 * 60 * 1000,         # 5分钟
    15 * 60 * 1000,        # 15分钟
    1 * 60 * 60 * 1000,    # 1小时
    6 * 60 * 60 * 1000,    # 6小时
    24 * 60 * 60 * 1000,   # 1天
]


@dataclass
class AggregateWindow:
    timestamp: int
    sum: float
    min: float
    max: float
    count: int

    @property
    def avg(self) -> float:
        if self.count == 0:
            return 0.0
        return self.sum / self.count

    def add_value(self, value: float):
        if self.count == 0:
            self.min = value
            self.max = value
        else:
            if value < self.min:
                self.min = value
            if value > self.max:
                self.max = value
        self.sum += value
        self.count += 1

    def merge(self, other: 'AggregateWindow'):
        if other.count == 0:
            return
        if self.count == 0:
            self.min = other.min
            self.max = other.max
        else:
            if other.min < self.min:
                self.min = other.min
            if other.max > self.max:
                self.max = other.max
        self.sum += other.sum
        self.count += other.count


def align_timestamp(ts: int, granularity_ms: int) -> int:
    return (ts // granularity_ms) * granularity_ms


def downsample_points(timestamps: List[int], values: List[float],
                      granularity_ms: int, agg_func: str) -> Tuple[List[int], List[float]]:
    if not timestamps or not values:
        return [], []

    windows: Dict[int, AggregateWindow] = {}

    for ts, val in zip(timestamps, values):
        aligned_ts = align_timestamp(ts, granularity_ms)
        if aligned_ts not in windows:
            windows[aligned_ts] = AggregateWindow(timestamp=aligned_ts, sum=0.0, min=0.0, max=0.0, count=0)
        windows[aligned_ts].add_value(val)

    sorted_windows = sorted(windows.values(), key=lambda w: w.timestamp)
    result_ts = []
    result_vals = []

    for window in sorted_windows:
        result_ts.append(window.timestamp)
        if agg_func == AGGREGATION_SUM:
            result_vals.append(window.sum)
        elif agg_func == AGGREGATION_AVG:
            result_vals.append(window.avg)
        elif agg_func == AGGREGATION_MIN:
            result_vals.append(window.min)
        elif agg_func == AGGREGATION_MAX:
            result_vals.append(window.max)
        elif agg_func == AGGREGATION_COUNT:
            result_vals.append(float(window.count))
        else:
            result_vals.append(window.avg)

    return result_ts, result_vals


@dataclass
class AggregatedChunk:
    start_time: int
    end_time: int
    granularity_ms: int
    num_points: int = 0
    timestamps_data: bytes = b''
    sum_data: bytes = b''
    min_data: bytes = b''
    max_data: bytes = b''
    count_data: bytes = b''
    _cache_valid: bool = False
    _timestamps: List[int] = field(default_factory=list)
    _sum_vals: List[float] = field(default_factory=list)
    _min_vals: List[float] = field(default_factory=list)
    _max_vals: List[float] = field(default_factory=list)
    _count_vals: List[float] = field(default_factory=list)

    def set_data(self, timestamps: List[int], sums: List[float], mins: List[float],
                 maxes: List[float], counts: List[int]):
        assert len(timestamps) == len(sums) == len(mins) == len(maxes) == len(counts)
        self.num_points = len(timestamps)
        self.timestamps_data = delta_encode_timestamps(timestamps)
        self.sum_data = xor_encode_values(sums)
        self.min_data = xor_encode_values(mins)
        self.max_data = xor_encode_values(maxes)
        self.count_data = xor_encode_values([float(c) for c in counts])
        self._cache_valid = False

    def _ensure_cache(self):
        if self._cache_valid:
            return
        self._timestamps = delta_decode_timestamps(self.timestamps_data, self.num_points)
        self._sum_vals = xor_decode_values(self.sum_data, self.num_points)
        self._min_vals = xor_decode_values(self.min_data, self.num_points)
        self._max_vals = xor_decode_values(self.max_data, self.num_points)
        count_floats = xor_decode_values(self.count_data, self.num_points)
        self._count_vals = count_floats
        self._cache_valid = True

    def get_values(self, agg_func: str) -> List[float]:
        self._ensure_cache()
        if agg_func == AGGREGATION_SUM:
            return self._sum_vals
        elif agg_func == AGGREGATION_AVG:
            return [s / c if c > 0 else 0.0 for s, c in zip(self._sum_vals, self._count_vals)]
        elif agg_func == AGGREGATION_MIN:
            return self._min_vals
        elif agg_func == AGGREGATION_MAX:
            return self._max_vals
        elif agg_func == AGGREGATION_COUNT:
            return self._count_vals
        else:
            return self._sum_vals

    def get_timestamps(self) -> List[int]:
        self._ensure_cache()
        return self._timestamps

    def get_range(self, start: int, end: int, agg_func: str) -> Tuple[List[int], List[float]]:
        self._ensure_cache()
        ts_list = []
        val_list = []
        vals = self.get_values(agg_func)
        for i, ts in enumerate(self._timestamps):
            if ts < start:
                continue
            if ts > end:
                break
            ts_list.append(ts)
            val_list.append(vals[i])
        return ts_list, val_list

    def size_bytes(self) -> int:
        return (len(self.timestamps_data) + len(self.sum_data) + len(self.min_data)
                + len(self.max_data) + len(self.count_data))


class AggregationLayer:
    def __init__(self, granularity_ms: int, chunk_duration_ms: int = None):
        self.granularity_ms = granularity_ms
        self.chunk_duration_ms = chunk_duration_ms or (granularity_ms * 120)
        self.chunks: List[AggregatedChunk] = []

    def _get_chunk_index(self, timestamp: int) -> int:
        return timestamp // self.chunk_duration_ms

    def _get_chunk_start(self, chunk_index: int) -> int:
        return chunk_index * self.chunk_duration_ms

    def build_from_raw(self, raw_series: ChunkedSeries):
        all_ts, all_vals = raw_series.read_range(
            raw_series.chunks[0].start_time if raw_series.chunks else 0,
            raw_series.chunks[-1].end_time if raw_series.chunks else 0
        )

        windows: Dict[int, AggregateWindow] = {}
        for ts, val in zip(all_ts, all_vals):
            aligned_ts = align_timestamp(ts, self.granularity_ms)
            if aligned_ts not in windows:
                windows[aligned_ts] = AggregateWindow(timestamp=aligned_ts, sum=0.0, min=0.0, max=0.0, count=0)
            windows[aligned_ts].add_value(val)

        sorted_windows = sorted(windows.values(), key=lambda w: w.timestamp)
        self.chunks = []

        if not sorted_windows:
            return

        chunk_windows: Dict[int, List[AggregateWindow]] = {}
        for w in sorted_windows:
            chunk_idx = self._get_chunk_index(w.timestamp)
            if chunk_idx not in chunk_windows:
                chunk_windows[chunk_idx] = []
            chunk_windows[chunk_idx].append(w)

        for chunk_idx, wins in sorted(chunk_windows.items()):
            chunk = AggregatedChunk(
                start_time=self._get_chunk_start(chunk_idx),
                end_time=wins[-1].timestamp + self.granularity_ms,
                granularity_ms=self.granularity_ms
            )
            ts_list = [w.timestamp for w in wins]
            sums = [w.sum for w in wins]
            mins = [w.min for w in wins]
            maxes = [w.max for w in wins]
            counts = [w.count for w in wins]
            chunk.set_data(ts_list, sums, mins, maxes, counts)
            self.chunks.append(chunk)

    def query_range(self, start: int, end: int, agg_func: str) -> Tuple[List[int], List[float]]:
        result_ts = []
        result_vals = []
        for chunk in self.chunks:
            if chunk.start_time <= end and chunk.end_time >= start:
                ts, vals = chunk.get_range(start, end, agg_func)
                result_ts.extend(ts)
                result_vals.extend(vals)
        return result_ts, result_vals

    def chunk_count(self) -> int:
        return len(self.chunks)

    def total_points(self) -> int:
        return sum(c.num_points for c in self.chunks)

    def size_bytes(self) -> int:
        return sum(c.size_bytes() for c in self.chunks)


class MultiGranularityAggregator:
    def __init__(self, granularities: List[int] = None):
        self.granularities = sorted(granularities or DEFAULT_GRANULARITIES_MS)
        self.layers: Dict[int, AggregationLayer] = {
            g: AggregationLayer(g) for g in self.granularities
        }

    def build_from_raw(self, raw_series: ChunkedSeries):
        for g in self.granularities:
            self.layers[g].build_from_raw(raw_series)

    def select_best_granularity(self, start: int, end: int, target_points: int = 500) -> int:
        time_range = end - start
        if time_range <= 0:
            return self.granularities[0]

        ideal_granularity = time_range // target_points

        best = self.granularities[0]
        for g in self.granularities:
            if g <= ideal_granularity:
                best = g
            else:
                break
        return best

    def query_downsampled(self, start: int, end: int, agg_func: str,
                          granularity_ms: int = None) -> Tuple[List[int], List[float]]:
        if granularity_ms is None:
            granularity_ms = self.select_best_granularity(start, end)

        if granularity_ms <= 0 or granularity_ms not in self.layers:
            return [], []

        layer = self.layers[granularity_ms]
        return layer.query_range(start, end, agg_func)

    def get_layer(self, granularity_ms: int) -> Optional[AggregationLayer]:
        return self.layers.get(granularity_ms)

    def all_granularities(self) -> List[int]:
        return list(self.granularities)
