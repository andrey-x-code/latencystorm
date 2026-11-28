# Running and Using LatencyStorm

## Requirements

Use Docker in Linux container mode, Docker Compose 2.24.4 or newer, and free local ports `8080–8083` and `9090`. Verification scripts require Python 3.10 or newer. The build images pin the Go and .NET versions.

## Start the Stack

From the repository root, create `deploy/compose/.env` using `deploy/compose/.env.example` as a template. Before the first startup, set three distinct alphanumeric passwords for the PostgreSQL administrator and the two service roles. PostgreSQL initializes the roles when it creates an empty data volume.

```powershell
$stack = @('--env-file', 'deploy/compose/.env', '-f', 'deploy/compose/compose.yaml', '-f', 'deploy/compose/compose.multi-agent.yaml')
docker compose @stack up --build -d --wait --wait-timeout 180
docker compose @stack ps
```

This configuration starts three agents. For a single agent, pass only `deploy/compose/compose.yaml`. Control API listens on `127.0.0.1:8080`, Results Service on `127.0.0.1:8081`, the primary Load Agent on `127.0.0.1:8082`, Demo Target on `127.0.0.1:8083`, and Prometheus on `127.0.0.1:9090`. PostgreSQL, Kafka, and control-plane gRPC use the internal Compose network.

## Run a Load Test

This example sends a total of 300 requests per second to Demo Target for 20 seconds. The agents resolve `demo-target:8080` inside the Compose network. Run load tests only against services you have permission to test.

```powershell
$control = 'http://127.0.0.1:8080'
$results = 'http://127.0.0.1:8081'
$scenario = Invoke-RestMethod "$control/scenarios" -Method Post -ContentType 'application/json' -Body (@{
    name = 'demo-300-rps'
    method = 'GET'
    url = 'http://demo-target:8080/'
    headers = @{}
    targetRps = 300
    durationSeconds = 20
    requestTimeoutMs = 1000
    concurrencyLimit = 32
} | ConvertTo-Json)
$run = Invoke-RestMethod "$control/runs" -Method Post -ContentType 'application/json' -Body (@{
    scenarioId = $scenario.id
} | ConvertTo-Json)
Invoke-RestMethod "$control/runs/$($run.id)"
```

To stop an active run, send `POST /runs/{id}/stop`.

```powershell
Invoke-RestMethod "$control/runs/$($run.id)/stop" -Method Post
```

Request the report after the run ends. If Results Service is still collecting measurements, repeat the request until the report state is `Complete` or `Incomplete`. The report endpoint may return `404` before Results Service stores the run manifest.

```powershell
$report = Invoke-RestMethod "$results/runs/$($run.id)/report"
$report | ConvertTo-Json -Depth 8
$assignment = $report.assignments[0].assignmentId
Invoke-RestMethod "$results/runs/$($run.id)/timeline?assignmentId=$assignment&limit=20"
```

To fetch the next page of the time series, pass the `nextAfter` value as the `after` query parameter. The Control API description is available at `GET /openapi.json`.

## Diagnostics and Verification

Run the end-to-end checks on a dedicated three-agent test stack. The script creates test data, recreates Demo Target, and simulates Kafka, agent, and coordinator failures.

```powershell
python tests/infrastructure/system_verification.py --project latencystorm --env-file deploy/compose/.env
```

The example uses the `latencystorm` Compose project. If you started Compose with `-p`, pass that project name to the script. The request rate check uses a three-second warm-up, a 15-second measurement window, and a tolerance of ±5%.

Run the build and contract checks from the repository root.

```powershell
docker build -f tests/infrastructure/Dockerfile.verify --target export --output type=local,dest=.artifacts/infrastructure .
python scripts/verify-contracts.py
```

## Stop the Stack

```powershell
docker compose @stack down
```

This command preserves the named PostgreSQL and Prometheus volumes. Kafka stores its log in the container filesystem. To pause the stack and keep the containers, use `docker compose @stack stop`.
