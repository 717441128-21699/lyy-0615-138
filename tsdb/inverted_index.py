from __future__ import annotations
from dataclasses import dataclass, field
from typing import Dict, Set, List, Optional, Union, Callable
import re
from .models import TimeSeriesID, Labels, Label


class LabelMatcher:
    def matches(self, label_value: str) -> bool:
        raise NotImplementedError


@dataclass(frozen=True)
class EqualMatcher(LabelMatcher):
    value: str

    def matches(self, label_value: str) -> bool:
        return label_value == self.value

    def __repr__(self):
        return f'="{self.value}"'


@dataclass(frozen=True)
class NotEqualMatcher(LabelMatcher):
    value: str

    def matches(self, label_value: str) -> bool:
        return label_value != self.value

    def __repr__(self):
        return f'!="{self.value}"'


@dataclass(frozen=True)
class RegexMatcher(LabelMatcher):
    pattern: re.Pattern

    def matches(self, label_value: str) -> bool:
        return bool(self.pattern.fullmatch(label_value))

    def __repr__(self):
        return f'=~"{self.pattern.pattern}"'


@dataclass(frozen=True)
class NotRegexMatcher(LabelMatcher):
    pattern: re.Pattern

    def matches(self, label_value: str) -> bool:
        return not bool(self.pattern.fullmatch(label_value))

    def __repr__(self):
        return f'!~"{self.pattern.pattern}"'


@dataclass(frozen=True)
class LabelSelector:
    label_name: str
    matcher: LabelMatcher

    def __repr__(self):
        return f"{self.label_name}{self.matcher}"


class InvertedIndex:
    def __init__(self):
        self.postings: Dict[str, Dict[str, Set[TimeSeriesID]]] = {}
        self.label_names: Set[str] = set()
        self.all_series: Set[TimeSeriesID] = set()

    def add_series(self, series_id: TimeSeriesID):
        if series_id in self.all_series:
            return

        self.all_series.add(series_id)

        for label in series_id.labels.labels:
            if label.name not in self.postings:
                self.postings[label.name] = {}
                self.label_names.add(label.name)
            if label.value not in self.postings[label.name]:
                self.postings[label.name][label.value] = set()
            self.postings[label.name][label.value].add(series_id)

    def remove_series(self, series_id: TimeSeriesID):
        if series_id not in self.all_series:
            return

        self.all_series.remove(series_id)

        for label in series_id.labels.labels:
            if label.name in self.postings and label.value in self.postings[label.name]:
                self.postings[label.name][label.value].discard(series_id)
                if not self.postings[label.name][label.value]:
                    del self.postings[label.name][label.value]
                    if not self.postings[label.name]:
                        del self.postings[label.name]
                        self.label_names.discard(label.name)

    def get_series_for_label_value(self, label_name: str, label_value: str) -> Set[TimeSeriesID]:
        if label_name not in self.postings:
            return set()
        return self.postings[label_name].get(label_value, set()).copy()

    def get_label_values(self, label_name: str) -> List[str]:
        if label_name not in self.postings:
            return []
        return sorted(self.postings[label_name].keys())

    def get_all_label_names(self) -> List[str]:
        return sorted(self.label_names)

    def _intersect_sets(self, sets: List[Set[TimeSeriesID]]) -> Set[TimeSeriesID]:
        if not sets:
            return set()
        if len(sets) == 1:
            return sets[0].copy()

        sorted_sets = sorted(sets, key=lambda s: len(s))
        result = sorted_sets[0].copy()
        for s in sorted_sets[1:]:
            result.intersection_update(s)
            if not result:
                break
        return result

    def _union_sets(self, sets: List[Set[TimeSeriesID]]) -> Set[TimeSeriesID]:
        if not sets:
            return set()
        result = set()
        for s in sets:
            result.update(s)
        return result

    def find_series(self, selectors: List[LabelSelector]) -> Set[TimeSeriesID]:
        if not selectors:
            return self.all_series.copy()

        positive_equal = []
        other_selectors = []

        for sel in selectors:
            if isinstance(sel.matcher, EqualMatcher):
                positive_equal.append(sel)
            else:
                other_selectors.append(sel)

        if positive_equal:
            candidate_sets = []
            for sel in positive_equal:
                series_set = self.get_series_for_label_value(sel.label_name, sel.matcher.value)
                candidate_sets.append(series_set)
            candidates = self._intersect_sets(candidate_sets)
        else:
            candidates = self.all_series.copy()

        if other_selectors:
            result = set()
            for series in candidates:
                match = True
                for sel in other_selectors:
                    label_value = series.labels.get(sel.label_name)
                    if isinstance(sel.matcher, EqualMatcher):
                        if label_value is None or not sel.matcher.matches(label_value):
                            match = False
                            break
                    elif isinstance(sel.matcher, NotEqualMatcher):
                        if label_value is None or not sel.matcher.matches(label_value):
                            match = False
                            break
                    elif isinstance(sel.matcher, RegexMatcher):
                        if label_value is None or not sel.matcher.matches(label_value):
                            match = False
                            break
                    elif isinstance(sel.matcher, NotRegexMatcher):
                        if label_value is None:
                            match = False
                            break
                        if not sel.matcher.matches(label_value):
                            match = False
                            break
                    else:
                        if label_value is None:
                            match = False
                            break
                if match:
                    result.add(series)
            return result
        else:
            return candidates

    def series_count(self) -> int:
        return len(self.all_series)
