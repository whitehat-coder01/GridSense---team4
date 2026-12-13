
import json
import logging
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen


BEACON_URL = (
    "https://cdefohsbowuuafbohiyc.supabase.co/"
    "functions/v1/coding-grader"
)

HACK = 1
TEAM = 4

logger = logging.getLogger(__name__)


INTEGER_METRICS = {
    "processed_total",
    "valid_total",
    "duplicates",
    "invalid",
    "consumer_lag",
    "throttle_events",
    "partitions",
    "produced_total",
    "late_events_total",
    "late_dropped_total",
    "late_stale_meter_total",
}

FLOAT_METRICS = {
    "hot_writes_ps",
    "ai_p95_ms",
    "ai_scored_ps",
    "sim_eps",
    "kafka_eps",
    "stream_eps",
    "ai_scored_ps",
}


def parse_live_metrics(values: dict[str, Any]) -> dict[str, Any]:
    parsed = dict(values)

    for key in (INTEGER_METRICS | FLOAT_METRICS) & parsed.keys():
        try:
            parsed[key] = (
                float(parsed[key])
                if key in FLOAT_METRICS
                else int(float(parsed[key]))
            )
        except (ValueError, TypeError):
            parsed[key] = 0

    return parsed


def build_beacon_payload(
    metrics: dict[str, Any],
    batch_report: dict[str, Any],
    beacon_key: str,
) -> dict[str, Any]:

    return {
        "action": "hack_beacon",
        "hack": HACK,
        "team": TEAM,
        "key": beacon_key,
        "m": {
            "sim_eps": float(metrics.get("sim_eps", 0)),
            "kafka_eps": float(metrics.get("kafka_eps", 0)),
            "partitions": int(metrics.get("partitions", 0)),
            "stream_eps": float(metrics.get("stream_eps", 0)),
            "lag": int(metrics.get("consumer_lag", 0)),
            "hot_writes_ps": float(metrics.get("hot_writes_ps", 0)),
            "ai_scored_ps": float(metrics.get("ai_scored_ps", 0)),
            "ai_p95_ms": float(metrics.get("ai_p95_ms", 0)),
            "e2e_p95_ms": float(metrics.get("e2e_p95_ms", 0)),
            "ws_clients": int(metrics.get("ws_clients", 0)),
            "gold_rows": int(batch_report.get("gold_rows", 0)),
            "dq_checks": int(batch_report.get("dq_checks", 0)),
            "produced_total": int(metrics.get("produced_total", 0)),
            "processed_total": int(metrics.get("processed_total", 0)),
        },
    }


def load_batch_report(path: Path) -> dict[str, Any]:
    try:
        with path.open(encoding="utf-8") as report_file:
            report = json.load(report_file)

    except FileNotFoundError:
        logger.warning(
            "Batch report is not available at %s",
            path,
        )
        return {}

    except (OSError, json.JSONDecodeError) as error:
        logger.warning(
            "Unable to read batch report at %s: %s",
            path,
            error,
        )
        return {}

    if not isinstance(report, dict):
        logger.warning(
            "Ignoring malformed batch report at %s: expected an object",
            path,
        )
        return {}

    return report


def post_beacon(payload: dict[str, Any], api_key: str) -> None:
    request = Request(
        BEACON_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "apikey": api_key,
            "Content-Type": "application/json",
        },
        method="POST",
    )

    try:
        with urlopen(request, timeout=5) as response:
            logger.info(
                "Saarthi beacon accepted: HTTP %s",
                response.status,
            )

    except HTTPError as error:
        response_body = error.read().decode(
            "utf-8",
            errors="replace",
        )

        logger.error(
            "Saarthi HTTP error: status=%s response=%s",
            error.code,
            response_body[:1000],
        )

        raise
