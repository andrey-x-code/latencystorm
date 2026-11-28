#!/usr/bin/env python3
"""Verify distribution, shared start, reports, and preparation failure against Demo Target."""

import argparse
from datetime import datetime
import json
import os
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import urlopen

from run_lifecycle import HOST, ROOT, api, wait_run_state


def new_run(rps: int) -> str:
    scenario = api("/scenarios", "POST", {
        "name": "agent-distribution-smoke",
        "method": "GET",
        "url": "http://demo-target:8080/",
        "headers": {},
        "targetRps": rps,
        "durationSeconds": 2,
        "requestTimeoutMs": 1000,
        "concurrencyLimit": 32,
    })
    deadline = time.monotonic() + 15
    while True:
        try:
            return api("/runs", "POST", {"scenarioId": scenario["id"]})["id"]
        except HTTPError as error:
            if error.code != 409 or time.monotonic() >= deadline:
                raise
            time.sleep(0.2)


def result(path: str) -> dict:
    with urlopen(f"http://{HOST}:8081{path}", timeout=5) as response:
        return json.load(response)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def check_completed(rps: int, shares: list[int]) -> None:
    run = new_run(rps)
    wait_run_state(run, "completed")
    details = api(f"/runs/{run}")
    assignments = details["assignments"]
    require([item["assignedRps"] for item in assignments] == shares, f"Unexpected shares: {assignments}")
    scheduled = datetime.fromisoformat(details["scheduledStartAt"].replace("Z", "+00:00"))
    for item in assignments:
        actual = datetime.fromisoformat(item["actualStartAt"].replace("Z", "+00:00"))
        require(0 <= (actual - scheduled).total_seconds() < 1, f"Unexpected start: {item}")

    deadline = time.monotonic() + 20
    while True:
        report = result(f"/runs/{run}/report")
        if report["reportState"] == "Complete" and report["runState"] is not None:
            break
        if report["reportState"] == "Incomplete" or time.monotonic() >= deadline:
            raise RuntimeError(f"Run {run} has no complete report: {report}")
        time.sleep(0.2)
    contributions = report["assignments"]
    require(report["plannedRequests"] == str(rps * 2), f"Unexpected plan: {report}")
    require(report["counters"]["scheduled"] == str(rps * 2), f"Unexpected total: {report}")
    require([item["agentId"] for item in contributions] == [item["agentId"] for item in assignments],
            f"Unexpected agent identities: {contributions}")
    for item, share in zip(contributions, shares, strict=True):
        require(item["counters"]["scheduled"] == str(share * 2), f"Unexpected contribution: {item}")
        require(int(item["counters"]["httpResponses"]) > 0, f"No HTTP responses: {item}")
        timeline = result(f"/runs/{run}/timeline?assignmentId={item['assignmentId']}&limit=1")
        require(timeline["points"][0]["sequence"] == "1", f"Unexpected timeline: {timeline}")


def smoke(project: str) -> None:
    compose = ["docker", "compose", "-p", project, "--env-file", "deploy/compose/.env.example",
               "-f", "deploy/compose/compose.yaml", "-f", "deploy/compose/compose.multi-agent.yaml"]
    check_completed(300, [100, 100, 100])
    check_completed(301, [101, 100, 100])
    check_completed(2, [1, 1])

    def recreate_agent(broker: str) -> None:
        subprocess.run(compose + ["up", "-d", "--no-deps", "--wait", "load-agent-03"],
                       env={**os.environ, "AGENT03_KAFKA_BROKERS": broker}, cwd=ROOT, check=True, timeout=90)

    recreate_agent("kafka:1")
    try:
        run = new_run(300)
        wait_run_state(run, "failed")
        details = api(f"/runs/{run}")
        require(details["failureReason"] == "PreparationRejected", f"Unexpected failure: {details}")
        require(len(details["assignments"]) == 3 and details["scheduledStartAt"] is None and
                all(item["actualStartAt"] is None for item in details["assignments"]), f"Run started: {details}")
    finally:
        recreate_agent("kafka:9092")
    check_completed(300, [100, 100, 100])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="latencystorm-agent-distribution")
    smoke(parser.parse_args().project)
    print("PASS: distribution, shared start, reports, preparation rejection, and reserve reuse.")
