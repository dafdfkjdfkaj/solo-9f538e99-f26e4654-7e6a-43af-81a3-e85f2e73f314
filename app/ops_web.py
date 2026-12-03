"""Ops console for Prometheus label-cardinality admission."""
from __future__ import annotations

import logging
import os
import threading
import time
from typing import Optional

from flask import Flask, Response, jsonify, render_template, request

from .core import OpsService, RuleError, SampleConfigError, ScrapeError, parse_drop_rules, rules_to_text
from .store import StateStore


def _store_from_env() -> Optional[StateStore]:
    data_dir = os.environ.get("OPS_DATA_DIR", "").strip()
    return StateStore(data_dir) if data_dir else None


def create_app(service: Optional[OpsService] = None) -> Flask:
    app = Flask(__name__)
    seeded_here = service is None
    restored = False
    if service is None:
        service = OpsService(
            limit=int(os.environ.get("SERIES_LIMIT", "20")),
            sample_url=os.environ.get("SAMPLE_URL", "http://sample-source:9101/metrics"),
            scrape_timeout=float(os.environ.get("SCRAPE_TIMEOUT", "5")),
            sample_base=os.environ.get("SAMPLE_BASE") or None,
            store=_store_from_env(),
        )
        # Recovery already happened in OpsService.__init__; only a first start
        # (nothing on the volume) may seed a fresh round.
        restored = service.served_meta().get("seq") is not None
    app.config["service"] = service

    @app.get("/")
    def index():
        return render_template("index.html", limit=service.limit)

    @app.get("/metrics")
    def metrics():
        body, meta = service.served_snapshot()
        return Response(
            body,
            mimetype="text/plain; version=0.0.4",
            headers={
                "X-Published-Seq": str(meta.get("seq") or ""),
                "X-Published-At": str(meta.get("published_at") or ""),
                "Cache-Control": "no-store",
            },
        )

    @app.get("/api/state")
    def state():
        return jsonify(service.state())

    @app.get("/api/rounds")
    def rounds():
        return jsonify({"rounds": [r.to_dict() for r in reversed(service.history())]})

    @app.post("/api/scrapes")
    def start_scrape():
        payload = request.get_json(silent=True) or {}
        mode = payload.get("mode", "normal")
        if mode not in ("normal", "trial"):
            return jsonify({"error": "mode must be 'normal' or 'trial'"}), 400
        drop_text = payload.get("drop_rules", "")
        if mode == "trial":
            try:
                parse_drop_rules(drop_text)
            except RuleError as exc:
                return jsonify({"error": f"invalid drop list: {exc}"}), 400
        try:
            retries = int(payload.get("retries", 0))
        except (TypeError, ValueError):
            return jsonify({"error": "retries must be an integer"}), 400
        if retries < 0 or retries > 5:
            return jsonify({"error": "retries must be between 0 and 5"}), 400
        job = service.start_scrape(mode=mode, drop_rules_text=drop_text, retries=retries)
        return jsonify({"job": job.to_dict()}), 202, {"Location": f"/api/scrapes/{job.id}"}

    @app.get("/api/scrapes/<job_id>")
    def get_scrape(job_id):
        job = service.get_job(job_id)
        if job is None:
            return jsonify({"error": "unknown job"}), 404
        return jsonify({"job": job.to_dict()})

    @app.get("/api/scrapes")
    def list_scrapes():
        return jsonify({"jobs": [j.to_dict() for j in service.jobs()]})

    @app.post("/api/sample")
    def configure_sample():
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return jsonify({"error": "JSON object expected"}), 400
        try:
            result = service.configure_sample(payload)
        except SampleConfigError as exc:
            return jsonify({"error": str(exc)}), 400
        except ScrapeError as exc:
            return jsonify({"error": str(exc)}), 502
        return jsonify(result)

    @app.post("/api/sample/reset")
    def reset_sample():
        try:
            return jsonify(service.reset_sample())
        except ScrapeError as exc:
            return jsonify({"error": str(exc)}), 502

    @app.get("/api/sample/status")
    def sample_status():
        try:
            return jsonify(service.fetch_sample_status())
        except ScrapeError as exc:
            return jsonify({"error": str(exc)}), 502

    @app.post("/api/drop-rules/validate")
    def validate_rules():
        payload = request.get_json(silent=True) or {}
        try:
            rules = parse_drop_rules(payload.get("drop_rules", ""))
        except RuleError as exc:
            return jsonify({"valid": False, "error": str(exc)}), 400
        return jsonify({"valid": True, "rules_text": rules_to_text(rules)})

    @app.get("/api/summary")
    def summary():
        meta = service.served_meta()
        rules = service.current_rules()
        return jsonify(
            {
                "limit": service.limit,
                "last_seq": meta.get("seq"),
                "last_published_at": meta.get("published_at"),
                "served_samples": meta.get("sample_count"),
                "rules_text": rules_to_text(rules),
            }
        )

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True})

    if seeded_here and not restored and os.environ.get("OPS_SEED", "1") == "1":
        _seed_async(service)
    return app


def _seed_async(service: OpsService) -> None:
    """Seed the served snapshot in the background so /metrics has data at startup.

    Startup races are expected under Compose; the sample source may still be
    booting, so seeding retries.  Failure is non-fatal: the console reports the
    empty state and a scrape can be retried from the UI.
    """
    log = logging.getLogger(__name__)

    def seed() -> None:
        for delay in (0.0, 0.5, 1.5, 3.0):
            time.sleep(delay)
            try:
                service.fetch_sample_status(timeout=1.0)
            except ScrapeError:
                continue
            job = service.seed(retries=1)
            deadline = time.time() + 10
            while time.time() < deadline:
                current = service.get_job(job.id)
                if current and current.status in {"accepted", "rejected", "failed"}:
                    log.info("startup seed scrape %s finished: %s", job.id, current.status)
                    return
                time.sleep(0.1)
            return
        log.warning("startup seed skipped: sample source unreachable")

    threading.Thread(target=seed, name="startup-seed", daemon=True).start()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    app = create_app()
    app.run(
        host=os.environ.get("OPS_HOST", "0.0.0.0"),
        port=int(os.environ.get("OPS_PORT", "8080")),
        threaded=True,
    )


if __name__ == "__main__":
    main()
