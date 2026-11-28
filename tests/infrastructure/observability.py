#!/usr/bin/env python3
"""Verify Prometheus on the three-agent Compose stack with Demo Target."""

import argparse
import json
import time
from urllib.parse import urlencode
from urllib.error import URLError
from urllib.request import urlopen
from uuid import UUID

import run_lifecycle
from agent_distribution import require


def sample(prometheus: str, expression: str) -> float:
    query = urlencode({"query": expression})
    with urlopen(f"{prometheus}/api/v1/query?{query}", timeout=5) as response:
        result = json.load(response)["data"]["result"]
    return float(result[0]["value"][1]) if result else 0


def wait_until(predicate, reason: str, timeout: int = 40) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except URLError:
            pass
        time.sleep(0.25)
    raise RuntimeError(reason)


def smoke(prometheus: str, slow: bool) -> None:
    def measure(expression: str) -> float:
        return sample(prometheus, expression)

    wait_until(lambda: measure('count(up{job="latencystorm"} == 1)') == 6 and
               measure("latencystorm_control_agents_available") == 3,
               "Expected six scrape targets and three registered agents")
    target_count = "latencystorm_demo_request_duration_seconds_count"
    target_sum = "latencystorm_demo_request_duration_seconds_sum"
    started = "sum(latencystorm_generator_started_total)"
    skipped = "sum(latencystorm_generator_skipped_concurrency_total)"
    consumed = "latencystorm_results_processed_total"
    expressions = (target_count, target_sum, started, skipped, consumed)
    before = {name: measure(name) for name in expressions}
    scenario = run_lifecycle.api("/scenarios", "POST", {
        "name": "observability-smoke", "method": "GET", "url": "http://demo-target:8080/",
        "targetRps": 60, "durationSeconds": 15, "headers": {},
        "requestTimeoutMs": 1000, "concurrencyLimit": 1,
    })
    run_id = UUID(run_lifecycle.api("/runs", "POST", {"scenarioId": scenario["id"]})["id"])
    wait_until(lambda: measure("sum(latencystorm_generator_target_rps)") == 60,
               "The assigned RPS was not scraped during generation")
    run_lifecycle.wait_run_state(run_id, "completed")
    wait_until(lambda: measure("sum(latencystorm_generator_target_rps)") == 0 and
               measure(target_count) > before[target_count] and measure(consumed) > before[consumed],
               "Final metrics were not scraped")
    deltas = {name: measure(name) - before[name] for name in expressions}
    average = deltas[target_sum] / deltas[target_count]
    require(deltas[started] > 0, f"No load starts were exported: {deltas}")
    require(measure("sum(latencystorm_generator_scheduler_lag_seconds_count)") > 0,
            "No scheduler lag observations were exported")
    if slow:
        require(average >= 0.2 and deltas[skipped] > deltas[started],
                f"Expected higher latency and concurrency skips: {average=}, {deltas=}")
    else:
        require(average < 0.1 and deltas[started] > 450,
                f"Expected a fast target with most slots started: {average=}, {deltas=}")
    print(f"PASS: {average=:.4f}s, starts={deltas[started]:g}, concurrency skips={deltas[skipped]:g}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--control", default=run_lifecycle.CONTROL)
    parser.add_argument("--prometheus", default="http://127.0.0.1:9090")
    parser.add_argument("--slow", action="store_true")
    args = parser.parse_args()
    run_lifecycle.CONTROL = args.control
    smoke(args.prometheus, args.slow)
