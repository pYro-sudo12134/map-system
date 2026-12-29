import argparse
import json
import math
from pathlib import Path
import time
from urllib.parse import urlencode
from urllib.request import urlopen


def samples(url, expression, start, end):
    params = urlencode({"query": expression, "start": start, "end": end, "step": 10})
    with urlopen(f"{url.rstrip('/')}/api/v1/query_range?{params}", timeout=30) as response:
        body = json.load(response)
    result = body["data"]["result"]
    if body["status"] != "success" or len(result) != 1:
        raise ValueError(f"Expected one series for {expression}")
    values = {int(t): float(value) for t, value in result[0]["values"]}
    ticks = range(start, end + 1, 10)
    if any(t not in values or not math.isfinite(values[t]) for t in ticks):
        raise ValueError(f"Missing observations for {expression}")
    return [values[t] for t in ticks]


def capture(url, queue, start, end):
    label = '{queue_name="' + queue + '"}'
    arrivals = samples(url, "sum(irate(sqs_jobs_sent_total" + label + "[30s])) * 10", start, end)
    count = "sum(increase(faas_service_seconds_count" + label + "[5m]))"
    total = "sum(increase(faas_service_seconds_sum" + label + "[5m]))"
    service = samples(url, total + " / clamp_min(" + count + ", 1)", start, end)
    known = next((value for value in service if value > 0), None)
    if known is None:
        raise ValueError(f"No completed work observed for {queue}")
    for i, value in enumerate(service):
        if value > 0:
            known = value
        service[i] = known
    return {"queue": queue, "arrivals": [round(n) for n in arrivals], "service_seconds": service}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--minutes", type=int, default=30)
    parser.add_argument("--output", default=Path("build/traces.json"), type=Path)
    args = parser.parse_args()
    if args.minutes < 5:
        parser.error("capture at least five minutes")
    end = int(time.time()) // 10 * 10 - 10
    start = end - args.minutes * 60 + 10
    traces = [capture(args.url, queue, start, end) for queue in ("SQS_GO", "SQS_SYNC")]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(traces), encoding="utf-8")


if __name__ == "__main__":
    main()
