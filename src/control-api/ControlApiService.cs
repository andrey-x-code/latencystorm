using System.Text.Json;
using Dapper;
using Npgsql;

/// <summary>
/// Обрабатывает операции API управления сценариями, запусками и регистрацией агентов.
/// </summary>
sealed class ControlApiService(NpgsqlDataSource db, AgentSessions sessions)
{
    /// <summary>
    /// Проверяет параметры сценария, сохраняет его и возвращает ответ с адресом созданного ресурса.
    /// </summary>
    public async Task<IResult> CreateScenarioAsync(ScenarioRequest request, CancellationToken ct)
    {
        var validation = request.Validate();
        if (validation is not null)
        {
            return Results.BadRequest(new { error = validation });
        }

        var id = Guid.NewGuid();
        await using var connection = await db.OpenConnectionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(
            """
            INSERT INTO scenarios (
                id, name, method, url, headers, body, target_rps,
                duration_seconds, request_timeout_ms, concurrency_limit
            )
            VALUES (
                @Id, @Name, @Method, @Url, CAST(@Headers AS jsonb), @Body, @TargetRps,
                @DurationSeconds, @RequestTimeoutMs, @ConcurrencyLimit
            )
            """,
            new
            {
                Id = id,
                request.Name,
                request.Method,
                request.Url,
                Headers = JsonSerializer.Serialize(request.Headers),
                request.Body,
                request.TargetRps,
                request.DurationSeconds,
                request.RequestTimeoutMs,
                request.ConcurrencyLimit
            },
            cancellationToken: ct));

        return Results.Created($"/scenarios/{id}", new
        {
            id,
            request.Name,
            request.Method,
            request.Url,
            request.Headers,
            request.Body,
            request.TargetRps,
            request.DurationSeconds,
            request.RequestTimeoutMs,
            request.ConcurrencyLimit
        });
    }

    /// <summary>
    /// Возвращает сценарии в порядке от новых к старым.
    /// </summary>
    public async Task<IResult> ListScenariosAsync(CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        var scenarios = await connection.QueryAsync<ScenarioRow>(new CommandDefinition(
            ScenarioRow.SelectSql + " ORDER BY created_at DESC", cancellationToken: ct));
        return Results.Ok(scenarios);
    }

    /// <summary>
    /// Возвращает сценарий по идентификатору или ответ об отсутствии ресурса.
    /// </summary>
    public async Task<IResult> GetScenarioAsync(Guid id, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        var scenario = await connection.QuerySingleOrDefaultAsync<ScenarioRow>(new CommandDefinition(
            ScenarioRow.SelectSql + " WHERE id = @Id", new { Id = id }, cancellationToken: ct));
        return scenario is null ? Results.NotFound() : Results.Ok(scenario);
    }

    /// <summary>
    /// Создаёт запуск со снимком сценария и резервирует свободных агентов в одной транзакции.
    /// </summary>
    public async Task<IResult> CreateRunAsync(RunRequest request, CancellationToken ct)
    {
        if (request.ScenarioId == Guid.Empty)
        {
            return Results.BadRequest(new { error = "scenarioId is required" });
        }

        if (!sessions.Initialized)
        {
            return Results.Problem(statusCode: 503, title: "Coordinator recovery in progress");
        }

        await using var connection = await db.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition("SELECT pg_advisory_xact_lock(71294022)",
            transaction: transaction, cancellationToken: ct));
        var scenario = await connection.QuerySingleOrDefaultAsync<ScenarioRow>(new CommandDefinition(
            ScenarioRow.SelectSql + " WHERE id = @ScenarioId FOR SHARE",
            new { request.ScenarioId }, transaction, cancellationToken: ct));
        if (scenario is null)
        {
            return Results.NotFound(new { error = "scenario not found" });
        }

        var snapshot = new
        {
            name = scenario.Name,
            method = scenario.Method,
            url = scenario.Url,
            headers = JsonSerializer.Deserialize<Dictionary<string, string>>(scenario.Headers),
            body = scenario.Body,
            targetRps = scenario.TargetRps,
            durationSeconds = scenario.DurationSeconds,
            requestTimeoutMs = scenario.RequestTimeoutMs,
            concurrencyLimit = scenario.ConcurrencyLimit
        };
        var active = await connection.ExecuteScalarAsync<bool>(new CommandDefinition(
            """
            SELECT EXISTS (SELECT 1 FROM runs WHERE state IN ('pending', 'running', 'stopping'))
                OR EXISTS (SELECT 1 FROM assignments WHERE safe_after > now())
                OR EXISTS (SELECT 1 FROM agents WHERE reserved_run_id IS NOT NULL)
            """,
            transaction: transaction, cancellationToken: ct));
        if (active)
        {
            return Results.Conflict(new { error = "an active run already exists" });
        }

        var agents = (await connection.QueryAsync<Guid>(new CommandDefinition(
            """
            SELECT id FROM agents
            WHERE id = ANY(@LiveAgents) AND state = 'ready' AND reserved_run_id IS NULL
            ORDER BY external_id COLLATE "C" LIMIT @Limit FOR UPDATE
            """,
            new { LiveAgents = sessions.ReadyIds(), Limit = scenario.TargetRps }, transaction, cancellationToken: ct))).ToArray();
        if (agents.Length == 0)
        {
            return Results.Conflict(new { error = "no ready agents available" });
        }

        var id = Guid.NewGuid();
        await connection.ExecuteAsync(new CommandDefinition(
            """
            INSERT INTO runs (id, scenario_id, scenario_snapshot, state)
            VALUES (@Id, @ScenarioId, CAST(@Snapshot AS jsonb), 'pending');
            """,
            new
            {
                Id = id,
                request.ScenarioId,
                Snapshot = JsonSerializer.Serialize(snapshot)
            },
            transaction, cancellationToken: ct));
        var quotient = scenario.TargetRps / agents.Length;
        var remainder = scenario.TargetRps % agents.Length;
        for (var index = 0; index < agents.Length; index++)
        {
            var assignment = new
            {
                Id = id,
                AssignmentId = Guid.NewGuid(),
                AgentId = agents[index],
                TargetRps = quotient + (index < remainder ? 1 : 0)
            };
            await connection.ExecuteAsync(new CommandDefinition("""
                INSERT INTO assignments (id, run_id, agent_id, target_rps, state)
                VALUES (@AssignmentId, @Id, @AgentId, @TargetRps, 'assigned');
                UPDATE agents SET reserved_run_id = @Id, state = 'busy' WHERE id = @AgentId;
                """, assignment, transaction, cancellationToken: ct));
        }

        await transaction.CommitAsync(ct);

        return Results.Created($"/runs/{id}", new { id, scenarioId = request.ScenarioId, state = "pending", snapshot });
    }

    /// <summary>
    /// Возвращает запуски в порядке от новых к старым.
    /// </summary>
    public async Task<IResult> ListRunsAsync(CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        var runs = await connection.QueryAsync<RunRow>(new CommandDefinition(
            RunRow.SelectSql + " ORDER BY created_at DESC", cancellationToken: ct));
        return Results.Ok(runs);
    }

    /// <summary>
    /// Возвращает состояние запуска и сохранённый снимок сценария.
    /// </summary>
    public async Task<IResult> GetRunAsync(Guid id, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        var run = await connection.QuerySingleOrDefaultAsync<RunDetailsRow>(new CommandDefinition(
            """
            SELECT id, scenario_id AS "ScenarioId", state, created_at AS "CreatedAt",
                stopped_at AS "StoppedAt", scenario_snapshot AS "Snapshot", scheduled_start_at AS "ScheduledStartAt",
                failure_reason AS "FailureReason"
            FROM runs WHERE id = @Id
            """,
            new { Id = id }, cancellationToken: ct));
        if (run is null)
        {
            return Results.NotFound();
        }

        run.Assignments = (await connection.QueryAsync<RunAssignmentResponse>(new CommandDefinition("""
            SELECT a.id AS "AssignmentId", g.external_id AS "AgentId", a.target_rps AS "AssignedRps",
                a.state AS "State", a.actual_start_at AS "ActualStartAt"
            FROM assignments a JOIN agents g ON g.id = a.agent_id WHERE a.run_id = @Id
            ORDER BY g.external_id COLLATE "C"
            """, new { Id = id }, cancellationToken: ct))).ToArray();
        return Results.Ok(run);
    }

    /// <summary>
    /// Переводит pending или running в stopping; повторный вызов сохраняет состояние и время остановки.
    /// </summary>
    public async Task<IResult> StopRunAsync(Guid id, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        var state = await connection.QuerySingleOrDefaultAsync<string>(new CommandDefinition(
            """
            UPDATE runs
            SET state = CASE WHEN state IN ('pending', 'running') THEN 'stopping' ELSE state END,
                stopped_at = CASE WHEN state IN ('pending', 'running') THEN now() ELSE stopped_at END
            WHERE id = @Id
            RETURNING state
            """,
            new { Id = id }, cancellationToken: ct));
        return state is null ? Results.NotFound() : Results.Ok(new { id, state });
    }

    /// <summary>
    /// Возвращает текущее краткое описание API в формате OpenAPI.
    /// </summary>
    public IResult GetOpenApi() => Results.Json(new
    {
        openapi = "3.0.3",
        info = new { title = "LatencyStorm Control API", version = "v1" },
        paths = new
        {
            scenarios = new { post = new { summary = "Create scenario" }, get = new { summary = "List scenarios" } },
            runs = new { post = new { summary = "Create run" }, get = new { summary = "List runs" } }
        }
    });
}
