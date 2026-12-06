#!/usr/bin/env python3
"""Compare Go handler duration for the six alternating GET /analyze runs."""

import json
from datetime import datetime
from pathlib import Path
from statistics import median
from urllib.parse import urlencode
from urllib.request import urlopen

log = Path(__file__).resolve().parents[1] / "evidence/logs"
windows = {}
for line in (log / "test-windows.log").read_text().splitlines():
    iso, run, action, *_ = line.split()
    if run.startswith("read-"):
        windows.setdefault(run, {})[action] = datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()

def instant(query, time):
    args = urlencode({"query": query, "time": time})
    with urlopen(f"http://127.0.0.1:19090/api/v1/query?{args}", timeout=10) as response:
        return json.load(response)

summary = {}
counter = 'stream_http_request_duration_seconds_count{route="analyze",method="GET"}'
duration = 'stream_http_request_duration_seconds_sum{route="analyze",method="GET"}'
for name, interval in windows.items():
    if "end" not in interval:
        continue
    sample_time = interval["start"] + 13
    total = instant(f"sum(increase({duration}[10s]))", sample_time)
    count = instant(f"sum(increase({counter}[10s]))", sample_time)
    if not total['data']['result'] or not count['data']['result']:
        continue
    total_value = float(total['data']['result'][0]['value'][1])
    count_value = float(count['data']['result'][0]['value'][1])
    if count_value:
        summary[name] = {"handler_average_ms": 1000 * total_value / count_value,
                         "estimated_requests": count_value,
                         "query_time_unix": sample_time, "window_seconds": 10,
                         "prometheus_sum": total, "prometheus_count": count}
(log / "cache-handler-comparison.json").write_text(json.dumps(summary, indent=2)+"\n")
for name, point in summary.items():
    print(name, round(point['handler_average_ms'], 3), round(point['estimated_requests']))
for mode in ("bypass", "cache"):
    values = [value["handler_average_ms"] for key, value in summary.items() if key.startswith("read-"+mode)]
    if values:
        print(mode, "median", median(values))
