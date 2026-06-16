from __future__ import annotations
from dataclasses import dataclass, field
from typing import Dict, List, Tuple, Optional, Set, Union
from enum import Enum

from .models import TimeSeriesID, Labels, Label, DataPoint
from .chunk_store import ChunkedSeries
from .inverted_index import InvertedIndex, LabelSelector, EqualMatcher, NotEqualMatcher, RegexMatcher, NotRegexMatcher
from .aggregation import MultiGranularityAggregator, downsample_points, align_timestamp, AGGREGATION_SUM, AGGREGATION_AVG, AGGREGATION_MIN, AGGREGATION_MAX, AGGREGATION_COUNT


class QueryResult:
    def __init__(self, series_id: TimeSeriesID, timestamps: List[int], values: List[float]):
        self.series_id = series_id
        self.timestamps = timestamps
        self.values = values

    def __repr__(self):
        return f"QueryResult({self.series_id}, {len(self.timestamps)} points)"

    def points(self) -> List[DataPoint]:
        return [DataPoint(ts, val) for ts, val in zip(self.timestamps, self.values)]


class TSDB:
    def __init__(self, chunk_duration_ms: int = None, granularities: List[int] = None):
        self.chunk_duration_ms = chunk_duration_ms or 2 * 60 * 60 * 1000  # 2小时
        self.series: Dict[TimeSeriesID, ChunkedSeries] = {}
        self.index = InvertedIndex()
        self.aggregators: Dict[TimeSeriesID, MultiGranularityAggregator] = {}
        self.granularities = granularities
        self._aggregation_dirty: Set[TimeSeriesID] = set()

    def _get_or_create_series(self, series_id: TimeSeriesID) -> ChunkedSeries:
        if series_id not in self.series:
            self.series[series_id] = ChunkedSeries(self.chunk_duration_ms)
            self.index.add_series(series_id)
            if self.granularities:
                self.aggregators[series_id] = MultiGranularityAggregator(self.granularities)
        return self.series[series_id]

    def write(self, metric: str, labels: Union[Dict[str, str], Labels], timestamp: int, value: float):
        if isinstance(labels, dict):
            labels_obj = Labels.from_dict(labels)
        else:
            labels_obj = labels
        series_id = TimeSeriesID(metric=metric, labels=labels_obj)
        series = self._get_or_create_series(series_id)
        series.write(timestamp, value)
        self._aggregation_dirty.add(series_id)

    def write_batch(self, metric: str, labels: Union[Dict[str, str], Labels],
                    timestamps: List[int], values: List[float]):
        if isinstance(labels, dict):
            labels_obj = Labels.from_dict(labels)
        else:
            labels_obj = labels
        series_id = TimeSeriesID(metric=metric, labels=labels_obj)
        series = self._get_or_create_series(series_id)
        series.write_batch(timestamps, values)
        self._aggregation_dirty.add(series_id)

    def _parse_label_selectors(self, label_query: Dict[str, str]) -> List[LabelSelector]:
        selectors = []
        for name, expr in label_query.items():
            if expr.startswith('=~'):
                import re
                pattern = re.compile(expr[2:])
                selectors.append(LabelSelector(name, RegexMatcher(pattern)))
            elif expr.startswith('!~'):
                import re
                pattern = re.compile(expr[2:])
                selectors.append(LabelSelector(name, NotRegexMatcher(pattern)))
            elif expr.startswith('!='):
                selectors.append(LabelSelector(name, NotEqualMatcher(expr[2:])))
            elif expr.startswith('='):
                selectors.append(LabelSelector(name, EqualMatcher(expr[1:])))
            else:
                selectors.append(LabelSelector(name, EqualMatcher(expr)))
        return selectors

    def _find_series(self, metric: str, label_query: Optional[Dict[str, str]] = None) -> Set[TimeSeriesID]:
        selectors = [LabelSelector('__name__', EqualMatcher(metric))]

        series_ids = set()
        for sid in self.series.keys():
            if sid.metric == metric:
                series_ids.add(sid)

        if not label_query:
            return series_ids

        label_selectors = self._parse_label_selectors(label_query)

        result = set()
        for sid in series_ids:
            match = True
            for sel in label_selectors:
                val = sid.labels.get(sel.label_name)
                if val is None:
                    if isinstance(sel.matcher, (EqualMatcher, RegexMatcher)):
                        match = False
                        break
                    continue
                if not sel.matcher.matches(val):
                    match = False
                    break
            if match:
                result.add(sid)

        return result

    def query_raw(self, metric: str, start: int, end: int,
                  label_query: Optional[Dict[str, str]] = None) -> List[QueryResult]:
        series_ids = self._find_series(metric, label_query)
        results = []

        for sid in series_ids:
            series = self.series.get(sid)
            if series is None:
                continue
            ts, vals = series.read_range(start, end)
            results.append(QueryResult(sid, ts, vals))

        return sorted(results, key=lambda r: repr(r.series_id))

    def query_downsampled(self, metric: str, start: int, end: int,
                          label_query: Optional[Dict[str, str]] = None,
                          agg_func: str = AGGREGATION_AVG,
                          granularity_ms: Optional[int] = None) -> List[QueryResult]:
        series_ids = self._find_series(metric, label_query)
        results = []

        for sid in series_ids:
            series = self.series.get(sid)
            if series is None:
                continue

            if granularity_ms is not None and granularity_ms > 0:
                ts_raw, vals_raw = series.read_range(start, end)
                ts, vals = downsample_points(ts_raw, vals_raw, granularity_ms, agg_func)
            else:
                ts, vals = series.read_range(start, end)

            results.append(QueryResult(sid, ts, vals))

        return sorted(results, key=lambda r: repr(r.series_id))

    def query_aggregated(self, metric: str, start: int, end: int,
                         label_query: Optional[Dict[str, str]] = None,
                         agg_func: str = AGGREGATION_AVG,
                         granularity_ms: Optional[int] = None,
                         use_preaggregated: bool = True) -> List[QueryResult]:
        series_ids = self._find_series(metric, label_query)
        results = []

        for sid in series_ids:
            series = self.series.get(sid)
            if series is None:
                continue

            if granularity_ms is None or granularity_ms <= 0:
                ts, vals = series.read_range(start, end)
                results.append(QueryResult(sid, ts, vals))
                continue

            if use_preaggregated and sid in self.aggregators:
                agg = self.aggregators[sid]
                layer = agg.get_layer(granularity_ms)
                if layer is not None and layer.total_points() > 0:
                    ts, vals = layer.query_range(start, end, agg_func)
                    results.append(QueryResult(sid, ts, vals))
                    continue

            ts_raw, vals_raw = series.read_range(start, end)
            ts, vals = downsample_points(ts_raw, vals_raw, granularity_ms, agg_func)
            results.append(QueryResult(sid, ts, vals))

        return sorted(results, key=lambda r: repr(r.series_id))

    def build_preaggregation(self, series_id: Optional[TimeSeriesID] = None):
        if series_id is not None:
            if series_id in self.series and series_id in self.aggregators:
                self.aggregators[series_id].build_from_raw(self.series[series_id])
                self._aggregation_dirty.discard(series_id)
            return

        for sid, agg in self.aggregators.items():
            if sid in self.series:
                agg.build_from_raw(self.series[sid])
        self._aggregation_dirty.clear()

    def series_count(self) -> int:
        return len(self.series)

    def total_points(self) -> int:
        return sum(s.total_points() for s in self.series.values())

    def total_size_bytes(self) -> int:
        size = sum(s.size_bytes() for s in self.series.values())
        for agg in self.aggregators.values():
            for layer in agg.layers.values():
                size += layer.size_bytes()
        return size

    def get_all_metrics(self) -> List[str]:
        metrics = set()
        for sid in self.series.keys():
            metrics.add(sid.metric)
        return sorted(metrics)

    def get_label_values(self, metric: str, label_name: str) -> List[str]:
        values = set()
        for sid in self.series.keys():
            if sid.metric == metric:
                val = sid.labels.get(label_name)
                if val is not None:
                    values.add(val)
        return sorted(values)

    def get_series_info(self, metric: str, label_query: Optional[Dict[str, str]] = None) -> List[dict]:
        series_ids = self._find_series(metric, label_query)
        info = []
        for sid in sorted(series_ids, key=lambda s: repr(s)):
            series = self.series.get(sid)
            if series is None:
                continue
            info.append({
                'id': sid,
                'metric': sid.metric,
                'labels': sid.labels.to_dict(),
                'num_points': series.total_points(),
                'num_chunks': series.chunk_count(),
                'size_bytes': series.size_bytes(),
            })
        return info
