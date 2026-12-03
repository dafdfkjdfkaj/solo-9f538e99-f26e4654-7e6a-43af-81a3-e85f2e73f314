"""A local Prometheus-style sample target used by the ops console.

The payload can be replaced at runtime, and responses can be delayed or made to
fail, so the console can be exercised against a realistic moving target.
"""
from __future__ import annotations

import json
import threading
import time
from typing import Dict, List

from flask import Flask, Response, jsonify, request

from .metrics_parse import Sample, render_samples


DEFAULT_DATASET: List[Dict] = [
    {"name": "http_requests_total", "labels": {"job": "payments", "instance": "a", "user_id": "u1001", "region": "eu"}, "value": 42},
    {"name": "http_requests_total", "labels": {"job": "payments", "instance": "a", "user_id": "u1002", "region": "eu"}, "value": 17},
    {"name": "http_requests_total", "labels": {"job": "payments", "instance": "b", "user_id": "u1003", "region": "us"}, "value": 9},
    {"name": "http_requests_total", "labels": {"job": "api", "instance": "a", "user_id": "u2001", "region": "eu"}, "value": 31},
    {"name": "http_requests_total", "labels": {"job": "api", "instance": "b", "user_id": "u2002", "region": "us"}, "value": 5},
    {"name": "node_cpu_seconds_total", "labels": {"instance": "a", "cpu": "0", "mode": "idle"}, "value": 1200},
    {"name": "node_cpu_seconds_total", "labels": {"instance": "a", "cpu": "0", "mode": "user"}, "value": 240},
    {"name": "process_open_fds", "labels": {"instance": "a", "service": "payments"}, "value": 22},
]


class SampleState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.dataset = [dict(item) for item in DEFAULT_DATASET]
        self.delay_ms = 0
        self.mode = "ok"  # ok | error | empty | garbage
        self.scrapes = 0

    def configure(self, payload: dict) -> None:
        with self._lock:
            if "dataset" in payload:
                dataset = payload["dataset"]
                if not isinstance(dataset, list):
                    raise ValueError("dataset must be a list")
                self.dataset = _validate_dataset(dataset)
            if "delay_ms" in payload:
                delay = int(payload["delay_ms"])
                if delay < 0 or delay > 60_000:
                    raise ValueError("delay_ms must be between 0 and 60000")
                self.delay_ms = delay
            if "mode" in payload:
                mode = str(payload["mode"])
                if mode not in ("ok", "error", "empty", "garbage"):
                    raise ValueError("mode must be one of ok, error, empty, garbage")
                self.mode = mode

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "dataset": [dict(item, labels=dict(item.get("labels", {}))) for item in self.dataset],
                "delay_ms": self.delay_ms,
                "mode": self.mode,
                "scrapes": self.scrapes,
                "sample_count": len(self.dataset),
            }

    def scrape(self) -> tuple[int, str]:
        with self._lock:
            self.scrapes += 1
            delay = self.delay_ms
            mode = self.mode
            dataset = [dict(item) for item in self.dataset]
        if delay:
            time.sleep(delay / 1000.0)
        if mode == "error":
            return 503, "sample source is configured to fail\n"
        if mode == "empty":
            return 200, ""
        if mode == "garbage":
            return 200, "# HELP broken metric\nbroken_metric{instance=\"a\" 12\n"
        samples = [
            Sample(name=item["name"], labels=dict(item.get("labels", {})), value=float(item.get("value", 0)))
            for item in dataset
        ]
        return 200, render_samples(samples)


def _validate_dataset(dataset: list) -> List[dict]:
    cleaned: List[dict] = []
    for index, item in enumerate(dataset):
        if not isinstance(item, dict):
            raise ValueError(f"dataset[{index}] must be an object")
        name = item.get("name")
        labels = item.get("labels", {})
        value = item.get("value", 0)
        if not isinstance(name, str) or not name:
            raise ValueError(f"dataset[{index}].name is required")
        if not isinstance(labels, dict):
            raise ValueError(f"dataset[{index}].labels must be an object")
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise ValueError(f"dataset[{index}].value must be a number")
        cleaned.append({"name": name, "labels": {str(k): str(v) for k, v in labels.items()}, "value": float(value)})
    return cleaned


def create_sample_app(state: SampleState | None = None) -> Flask:
    app = Flask(__name__)
    app.config["sample_state"] = state or SampleState()

    @app.get("/metrics")
    def metrics():
        status, body = app.config["sample_state"].scrape()
        return Response(body, status=status, mimetype="text/plain; version=0.0.4")

    @app.get("/api/status")
    def status():
        return jsonify(app.config["sample_state"].snapshot())

    @app.post("/api/config")
    def config():
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return jsonify({"error": "JSON object expected"}), 400
        try:
            app.config["sample_state"].configure(payload)
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify(app.config["sample_state"].snapshot())

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True})

    @app.post("/api/reset")
    def reset():
        state = app.config["sample_state"]
        with state._lock:  # noqa: SLF001 - test/ops helper
            state.dataset = [dict(item) for item in DEFAULT_DATASET]
            state.delay_ms = 0
            state.mode = "ok"
            state.scrapes = 0
        return jsonify(state.snapshot())

    return app


def main() -> None:
    import os

    state = SampleState()
    app = create_sample_app(state)
    app.run(host=os.environ.get("SAMPLE_HOST", "0.0.0.0"), port=int(os.environ.get("SAMPLE_PORT", "9101")), threaded=True)


if __name__ == "__main__":
    main()
