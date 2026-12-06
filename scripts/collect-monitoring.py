#!/usr/bin/env python3
"""Save raw Prometheus range queries for the recorded k6 test window."""

import json
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen


def get(path, **params):
    url = "http://127.0.0.1:19090/api/v1/" + path + "?" + urlencode(params)
    with urlopen(url, timeout=15) as result:
        return json.load(result)


def main():
    if len(sys.argv) != 3:
        raise SystemExit("Usage: collect-monitoring.py <UTC start> <UTC end>")
    start, end = [datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() for value in sys.argv[1:]]
    expressions = {
        "successful_rps": 'sum(rate(stream_http_requests_total{route="metrics",status="200"}[30s]))',
        "ingest_latency_p95_seconds": 'histogram_quantile(0.95,sum by (le)(rate(stream_http_request_duration_seconds_bucket{route="metrics"}[30s])))',
        "anomalies_per_minute": "sum(rate(stream_anomalies_total[1m])) * 60",
        "available_replicas": 'kube_deployment_status_replicas_available{deployment="go-stream-analytics"}',
        "desired_replicas": 'kube_horizontalpodautoscaler_status_desired_replicas{horizontalpodautoscaler="go-stream-analytics"}',
        "cpu_millicores_by_pod": '1000 * rate(process_cpu_seconds_total{job="go-stream-analytics"}[30s])',
    }
    destination = Path(__file__).resolve().parents[1] / "evidence" / "logs"
    destination.mkdir(parents=True, exist_ok=True)
    for name, expression in expressions.items():
        data = {"query": expression, **get("query_range", query=expression, start=start, end=end, step=5)}
        (destination / f"prometheus-{name}.json").write_text(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main()
