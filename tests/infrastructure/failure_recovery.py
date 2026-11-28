#!/usr/bin/env python3
"""Verify bounded recovery on the local three-agent Compose stack."""

import argparse
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import urlopen

from run_lifecycle import CONTROL, ROOT, api, wait_run_state
from agent_distribution import require, result


def wait_for(read, ready, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        try:
            value = read()
        except (OSError, HTTPError):
            value = None
        if value is not None and ready(value):
            return value
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Recovery deadline exceeded. Last observation: {value}")
        time.sleep(0.2)


def new_run(duration):
    scenario = api("/scenarios", "POST", {
        "name": "failure-recovery-smoke", "method": "GET", "url": "http://demo-target:8080/",
        "headers": {}, "targetRps": 30, "durationSeconds": duration,
        "requestTimeoutMs": 1000, "concurrencyLimit": 8,
    })
    run = wait_for(lambda: api("/runs", "POST", {"scenarioId": scenario["id"]}), lambda _: True)
    wait_run_state(run["id"], "running")
    require(len(api(f"/runs/{run['id']}")["assignments"]) == 3, "Expected three agents")
    return run["id"]


def report(run, state, run_state):
    return wait_for(lambda: result(f"/runs/{run}/report"),
                    lambda value: value["reportState"] == state and value["runState"] == run_state, 70)


def kafka_unready():
    try:
        with urlopen(f"{CONTROL}/ready", timeout=3):
            return False
    except HTTPError as error:
        if error.code != 503:
            raise
        return True


def smoke(project, env_file="deploy/compose/.env.example"):
    compose = ["docker", "compose", "-p", project, "--env-file", env_file,
               "-f", "deploy/compose/compose.yaml", "-f", "deploy/compose/compose.multi-agent.yaml"]

    def command(*args):
        subprocess.run(compose + list(args), cwd=ROOT, check=True, timeout=60)

    lost = new_run(10)
    command("kill", "load-agent-03")
    try:
        wait_run_state(lost, "failed")
        details = api(f"/runs/{lost}")
        require(details["failureReason"] == "AgentLost", f"Unexpected failure: {details}")
        states = {item["agentId"]: item["state"] for item in details["assignments"]}
        require(states == {"agent-01": "cancelled", "agent-02": "cancelled", "agent-03": "failed"},
                f"Other agents did not stop: {states}")
        missing = report(lost, "Incomplete", "Failed")
        require("MissingFinalBatch" in missing["reasons"], f"Missing final not detected: {missing}")
    finally:
        command("up", "-d", "--no-deps", "--wait", "load-agent-03")

    interrupted = new_run(20)
    command("kill", "control-api")
    command("start", "control-api")
    details = wait_for(lambda: api(f"/runs/{interrupted}"), lambda value: value["state"] == "failed")
    require(details["failureReason"] == "CoordinatorRestarted", f"Unexpected recovery: {details}")
    stopped = report(interrupted, "Complete", "Failed")
    require(int(stopped["counters"]["scheduled"]) < 600, f"Agents ignored coordinator loss: {stopped}")

    recovering = new_run(20)
    command("pause", "kafka")
    try:
        wait_for(kafka_unready, bool, timeout=15)
        require(api(f"/runs/{recovering}")["state"] == "running", "Run stopped during a transient Kafka outage")
    finally:
        command("unpause", "kafka")
    recovered = report(recovering, "Complete", "Completed")
    require(recovered["counters"]["scheduled"] == "600", f"Unexpected recovered counters: {recovered}")

    unavailable = new_run(4)
    command("pause", "kafka")
    try:
        wait_run_state(unavailable, "completed")
        incomplete = report(unavailable, "Incomplete", "Completed")
        require("MeasurementsLost" in incomplete["reasons"], f"Delivery loss not recorded: {incomplete}")
    finally:
        command("unpause", "kafka")
    print("PASS: agent loss, coordinator restart, Kafka recovery and delivery deadline.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="latencystorm-failure-recovery")
    smoke(parser.parse_args().project)
