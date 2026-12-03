"""Minimal, dependency-free parser for the Prometheus text exposition format.

Only the pieces this service needs are modelled: sample lines made of a metric
name, an optional label set, and a numeric value. Comments, blank lines and
``# HELP`` / ``# TYPE`` metadata are skipped. Histogram/summary quantile labels
are ordinary labels here -- the point of the exercise is label cardinality, not
metric-type semantics.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Tuple

# Metric name follows the Prometheus grammar: [a-zA-Z_:][a-zA-Z0-9_:]*
# Label names: [a-zA-Z_][a-zA-Z0-9_]*
_NAME_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_:")
_LABEL_START = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_")
_LABEL_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_")


class MetricsParseError(ValueError):
    """Raised when a line in the exposition format cannot be understood."""


@dataclass(frozen=True)
class Sample:
    name: str
    labels: Dict[str, str]
    value: float

    def series_key(self, labels: Dict[str, str] | None = None) -> Tuple:
        """Identity of a time series: metric name plus the effective label set."""
        effective = self.labels if labels is None else labels
        return (self.name, tuple(sorted(effective.items())))

    def label_text(self) -> str:
        """Human-readable label set, e.g. ``{instance="a", job="api"}``."""
        if not self.labels:
            return "{}"
        inner = ", ".join(f'{k}="{v}"' for k, v in sorted(self.labels.items()))
        return "{" + inner + "}"


def _parse_labels(raw: str, lineno: int) -> Dict[str, str]:
    labels: Dict[str, str] = {}
    i, n = 0, len(raw)
    while i < n:
        while i < n and raw[i] in " \t":
            i += 1
        if i >= n:
            break
        start = i
        while i < n and raw[i] in _LABEL_CHARS:
            i += 1
        name = raw[start:i]
        if not name or name[0] not in _LABEL_START:
            raise MetricsParseError(f"line {lineno}: invalid label name near {raw[start:]!r}")
        while i < n and raw[i] in " \t":
            i += 1
        if i >= n or raw[i] != "=":
            raise MetricsParseError(f"line {lineno}: expected '=' after label {name!r}")
        i += 1
        while i < n and raw[i] in " \t":
            i += 1
        if i >= n or raw[i] != '"':
            raise MetricsParseError(f"line {lineno}: expected quoted value for label {name!r}")
        i += 1
        buf: List[str] = []
        while i < n:
            ch = raw[i]
            if ch == "\\" and i + 1 < n:
                nxt = raw[i + 1]
                buf.append({"n": "\n", "\\": "\\", '"': '"'}.get(nxt, "\\" + nxt))
                i += 2
                continue
            if ch == '"':
                i += 1
                break
            buf.append(ch)
            i += 1
        else:
            raise MetricsParseError(f"line {lineno}: unterminated label value for {name!r}")
        if name in labels:
            raise MetricsParseError(f"line {lineno}: duplicate label {name!r}")
        labels[name] = "".join(buf)
        while i < n and raw[i] in " \t":
            i += 1
        if i < n and raw[i] == ",":
            i += 1
    return labels


def parse_sample_line(line: str, lineno: int = 0) -> Sample:
    text = line.strip()
    if not text or text.startswith("#"):
        raise MetricsParseError(f"line {lineno}: not a sample line")
    i, n = 0, len(text)
    while i < n and text[i] in _NAME_CHARS:
        i += 1
    name = text[:i]
    if not name or name[0] not in _LABEL_START:
        raise MetricsParseError(f"line {lineno}: invalid metric name")
    while i < n and text[i] in " \t":
        i += 1
    labels: Dict[str, str] = {}
    if i < n and text[i] == "{":
        depth = 0
        start = i
        in_quote = False
        while i < n:
            ch = text[i]
            if in_quote:
                if ch == "\\":
                    i += 2
                    continue
                if ch == '"':
                    in_quote = False
            elif ch == '"':
                in_quote = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    i += 1
                    break
            i += 1
        if depth != 0:
            raise MetricsParseError(f"line {lineno}: unbalanced braces")
        labels = _parse_labels(text[start + 1 : i - 1], lineno)
        while i < n and text[i] in " \t":
            i += 1
    rest = text[i:].strip()
    if not rest:
        raise MetricsParseError(f"line {lineno}: missing sample value")
    parts = rest.split()
    if len(parts) > 2:
        raise MetricsParseError(f"line {lineno}: unexpected extra fields")
    value_raw = parts[0]
    try:
        value = float(value_raw)
    except ValueError as exc:
        raise MetricsParseError(f"line {lineno}: non-numeric value {value_raw!r}") from exc
    if len(parts) == 2:
        try:
            float(parts[1])
        except ValueError as exc:
            raise MetricsParseError(f"line {lineno}: non-numeric timestamp {parts[1]!r}") from exc
    if math.isnan(value):
        raise MetricsParseError(f"line {lineno}: NaN values are not imported")
    return Sample(name=name, labels=labels, value=value)


def parse_samples(text: str) -> List[Sample]:
    """Parse a whole exposition payload, skipping comments and metadata."""
    samples: List[Sample] = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        samples.append(parse_sample_line(line, lineno))
    return samples


def render_samples(samples: Iterable[Sample]) -> str:
    out: List[str] = []
    for s in samples:
        out.append(f"{s.name}{s.label_text()} {s.value!r}")
    return "\n".join(out) + ("\n" if out else "")
