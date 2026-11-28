#!/usr/bin/env python3
"""Verify the MVP against a dedicated three-agent Compose stack."""

import argparse
from datetime import datetime, timedelta
import os
import subprocess
from urllib.parse import urlencode
from urllib.request import urlopen

import report_ingestion
import failure_recovery
from run_lifecycle import CONTROL, ROOT, api, wait_run_state
from agent_distribution import require


def create_run(rps, duration, timeout, concurrency):
    scenario = api("/scenarios", "POST", {
        "name": "system-verification-demo", "method": "GET", "url": "http://demo-target:8080/",
        "headers": {}, "targetRps": rps, "durationSeconds": duration,
        "requestTimeoutMs": timeout, "concurrencyLimit": concurrency,
    })
    return api("/runs", "POST", {"scenarioId": scenario["id"]})["id"]


def check_rps():
    rps, duration, warmup, window = 300, 20, 3, 15
    run = create_run(rps, duration, 1000, 32)
    wait_run_state(run, "completed")
    report = failure_recovery.report(run, "Complete", "Completed")
    assignments = report["assignments"]
    require([item["assignedRps"] for item in assignments] == [100, 100, 100],
            "Expected three equal contributions")
    require(int(report["counters"]["httpResponses"]) == int(report["counters"]["started"]) and
            report["counters"]["httpErrors"] == "0", "Expected healthy HTTP responses")
    start = datetime.fromisoformat(api(f"/runs/{run}")["scheduledStartAt"])
    starts = 0
    for assignment in assignments:
        query = urlencode({"assignmentId": assignment["assignmentId"], "limit": 100})
        points = report_ingestion.get(run, f"timeline?{query}")["points"]
        points = [point for point in points if warmup < int(point["sequence"]) <= warmup + window]
        require(len(points) == window, f"Incomplete measurement window for {assignment['agentId']}")
        for offset, point in enumerate(points, warmup):
            require(datetime.fromisoformat(point["startAt"]) == start + timedelta(seconds=offset) and
                    datetime.fromisoformat(point["endAt"]) == start + timedelta(seconds=offset + 1),
                    f"Unexpected window boundaries in sequence {point['sequence']}")
            starts += int(point["counters"]["started"])
    actual = starts / window
    require(abs(actual - rps) <= rps * 0.05, f"Observed {actual:g} RPS, expected {rps} ±5%")
    print(f"PASS: {actual:g}/{rps} starts/s after {warmup}s warmup over {window}s.", flush=True)


def check_stop():
    run = create_run(30, 30, 1000, 8)
    wait_run_state(run, "running")
    api(f"/runs/{run}/stop", "POST")
    wait_run_state(run, "cancelled")
    report = failure_recovery.report(run, "Complete", "Stopped")
    require(int(report["counters"]["scheduled"]) < 900, f"Stop did not shorten generation: {run}")
    print("PASS: manual stop shortened generation and preserved the report.", flush=True)


def check_timeouts():
    run = create_run(30, 4, 50, 8)
    wait_run_state(run, "completed")
    counters = failure_recovery.report(run, "Complete", "Completed")["counters"]
    require(int(counters["started"]) > 0 and counters["timeouts"] == counters["started"] and
            counters["httpResponses"] == "0", f"Unexpected timeout accounting: {counters}")
    print("PASS: Demo Target timeouts are separate from HTTP responses.", flush=True)


def smoke(project, env_file):
    compose = ["docker", "compose", "-p", project, "--env-file", env_file,
               "-f", "deploy/compose/compose.yaml", "-f", "deploy/compose/compose.multi-agent.yaml"]

    def demo_target(delay):
        env = {**os.environ, "DEMO_DELAY_MS": str(delay), "DEMO_STATUS_CODE": "200", "DEMO_ERROR_RATE": "0"}
        subprocess.run(compose + ["up", "-d", "--no-deps", "--wait", "--wait-timeout", "60", "demo-target"],
                       env=env, cwd=ROOT, check=True, timeout=75)

    def agents_ready():
        with urlopen(f"{CONTROL}/metrics", timeout=5) as response:
            return "latencystorm_control_agents_available 3" in response.read().decode().splitlines()

    subprocess.run(["docker", "info", "--format",
                    "Docker {{.ServerVersion}}, {{.OperatingSystem}}, {{.Architecture}}, "
                    "{{.NCPU}} CPUs, {{.MemTotal}} bytes RAM"], check=True, timeout=15)
    report_ingestion.smoke(project, env_file)
    failure_recovery.wait_for(agents_ready, bool)
    demo_target(0)
    check_rps()
    check_stop()
    try:
        demo_target(250)
        check_timeouts()
    finally:
        demo_target(0)
    failure_recovery.smoke(project, env_file)
    print("PASS: MVP verification completed.", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="latencystorm-system-verification")
    parser.add_argument("--env-file", default="deploy/compose/.env.example")
    args = parser.parse_args()
    smoke(args.project, args.env_file)
