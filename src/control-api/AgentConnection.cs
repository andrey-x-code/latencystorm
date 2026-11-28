using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using System.Text.RegularExpressions;
using Dapper;
using Google.Protobuf;
using Timestamp = Google.Protobuf.WellKnownTypes.Timestamp;
using Grpc.Core;
using LatencyStorm.Contracts.V1;
using Npgsql;

/// <summary>Хранит до 64 живых сессий и допускает только одну сессию на стабильный идентификатор.</summary>
sealed class AgentSessions
{
    private readonly ConcurrentDictionary<string, Guid> sessions = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim capacity = new(64, 64);

    public bool Initialized { get; set; }

    /// <summary>Резервирует место для потока до завершения регистрации.</summary>
    public bool TryConnect(string agentId)
    {
        if (!capacity.Wait(0))
        {
            return false;
        }

        if (sessions.TryAdd(agentId, Guid.Empty))
        {
            return true;
        }

        capacity.Release();
        return false;
    }

    /// <summary>Публикует идентификатор агента после подтверждения регистрации.</summary>
    public void SetReady(string agentId, Guid id) => sessions[agentId] = id;

    /// <summary>Возвращает снимок зарегистрированных потоков для выбора агентов в БД.</summary>
    public Guid[] ReadyIds() => sessions.Values.Where(id => id != Guid.Empty).ToArray();

    /// <summary>Убирает поток из выбора, сохраняя право на очистку его записи в БД.</summary>
    public void SetOffline(string agentId) => sessions[agentId] = Guid.Empty;

    /// <summary>Освобождает место после завершения очистки назначения.</summary>
    public void Disconnect(string agentId)
    {
        sessions.TryRemove(agentId, out _);
        capacity.Release();
    }
}

/// <summary>Сопоставляет сохранённые назначения с командами живых сессий.</summary>
sealed partial class AgentConnection(NpgsqlDataSource db, AgentSessions sessions, ResultsIngestion.ResultsIngestionClient results,
    ILogger<AgentConnection> logger) : AgentControl.AgentControlBase
{
    /// <summary>Проверяет допустимые символы стабильного идентификатора агента.</summary>
    [GeneratedRegex("^[A-Za-z0-9._-]{1,128}\\z")]
    private static partial Regex AgentIdPattern();

    /// <summary>Регистрирует поток и последовательно обслуживает команды и ответы.</summary>
    public override async Task Connect(IAsyncStreamReader<AgentMessage> input, IServerStreamWriter<CoordinatorMessage> output,
        ServerCallContext context)
    {
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        lifetime.CancelAfter(TimeSpan.FromSeconds(5));
        if (!await input.MoveNext(lifetime.Token))
        {
            return;
        }

        var registration = input.Current;
        if (registration.Register?.ProtocolVersion != 1 || !AgentIdPattern().IsMatch(registration.AgentId) ||
            !Guid.TryParseExact(registration.SessionId, "D", out var sessionId) || sessionId == Guid.Empty)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid registration"));
        }

        if (!sessions.TryConnect(registration.AgentId))
        {
            throw new RpcException(new Status(StatusCode.ResourceExhausted, "Duplicate agent session or session limit reached"));
        }

        lifetime.CancelAfter(Timeout.InfiniteTimeSpan);
        Guid? agent = null;
        Task<bool>? read = null;
        ActiveAssignment? active = null;
        var failure = FailureReason.AgentLost;
        try
        {
            agent = await RegisterAsync(registration.AgentId, lifetime.Token);
            await output.WriteAsync(new CoordinatorMessage
            {
                SessionId = registration.SessionId,
                CommandId = Guid.NewGuid().ToString(),
                Registered = new RegistrationAccepted
                {
                    ProtocolVersion = 1,
                    HeartbeatIntervalMs = 1000,
                    LeaseDurationMs = 5000,
                    CoordinatorTime = Timestamp.FromDateTime(DateTime.UtcNow)
                }
            }, lifetime.Token);
            sessions.SetReady(registration.AgentId, agent.Value);

            var heartbeat = Stopwatch.GetTimestamp();
            read = input.MoveNext(lifetime.Token);
            while (!lifetime.IsCancellationRequested)
            {
                if (read.IsCompleted)
                {
                    if (!await read)
                    {
                        break;
                    }

                    var message = input.Current;
                    if (message.SessionId != registration.SessionId || message.AgentId != registration.AgentId)
                    {
                        throw new RpcException(new Status(StatusCode.InvalidArgument, "Wrong agent session"));
                    }

                    if (message.Heartbeat is not null)
                    {
                        heartbeat = Stopwatch.GetTimestamp();
                    }

                    if (active is not null && await HandleAsync(active, message, lifetime.Token))
                    {
                        active = null;
                    }

                    read = input.MoveNext(lifetime.Token);
                }

                if (Stopwatch.GetElapsedTime(heartbeat) >= TimeSpan.FromSeconds(5))
                {
                    break;
                }

                active = await AdvanceAsync(active, agent.Value, output, registration.SessionId, lifetime.Token);
                await Task.WhenAny(read, Task.Delay(200, lifetime.Token));
            }
        }
        catch (AssignmentException exception)
        {
            failure = exception.Reason;
            logger.LogWarning("Assignment ended: {RunId} {AssignmentId} {AgentId} {Reason}",
                active?.RunId, active?.AssignmentId, registration.AgentId, failure);
        }
        finally
        {
            sessions.SetOffline(registration.AgentId);
            lifetime.Cancel();
            try
            {
                if (read is not null)
                {
                    try
                    {
                        await read;
                    }
                    catch (Exception exception) when (exception is OperationCanceledException or IOException or RpcException)
                    {
                        logger.LogDebug("Agent stream closed: {AgentId} {SessionId}", registration.AgentId, registration.SessionId);
                    }
                }

                if (agent is Guid id)
                {
                    using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    await DisconnectAsync(id, failure, cleanup.Token);
                }
            }
            finally
            {
                sessions.Disconnect(registration.AgentId);
            }
        }
    }

    /// <summary>Восстанавливает реестр при первой регистрации и проверяет безопасный срок для подключаемого агента.</summary>
    private async Task<Guid> RegisterAsync(string agentId, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition("SELECT pg_advisory_xact_lock(71294022)",
            transaction: tx, cancellationToken: ct));
        if (!sessions.Initialized)
        {
            await connection.ExecuteAsync(new CommandDefinition("""
                UPDATE agents SET state = 'offline', reserved_run_id = NULL;
                UPDATE assignments SET state = 'failed' WHERE run_id IN (
                    SELECT id FROM runs WHERE state IN ('pending','running','stopping'))
                    AND state IN ('assigned','ready','running');
                UPDATE runs SET state = 'failed', failure_reason = 'CoordinatorRestarted'
                WHERE state IN ('pending','running','stopping');
                """, transaction: tx, cancellationToken: ct));
        }

        var unsafeAgent = await connection.ExecuteScalarAsync<bool>(new CommandDefinition("""
            SELECT EXISTS (SELECT 1 FROM assignments a JOIN agents g ON g.id = a.agent_id
                WHERE g.external_id = @AgentId AND a.safe_after > now())
            """, new { AgentId = agentId }, tx, cancellationToken: ct));
        if (unsafeAgent)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Previous lease has not drained"));
        }
        var id = await connection.QuerySingleAsync<Guid>(new CommandDefinition("""
            INSERT INTO agents (id, external_id, state) VALUES (@Id, @ExternalId, 'ready')
            ON CONFLICT (external_id) DO UPDATE SET state = 'ready' RETURNING id
            """, new { Id = Guid.NewGuid(), ExternalId = agentId }, tx, cancellationToken: ct));
        await tx.CommitAsync(ct);
        sessions.Initialized = true;
        return id;
    }

    /// <summary>Читает резервирование и остановку из БД; продлевает только действующее разрешение.</summary>
    private async Task<ActiveAssignment?> AdvanceAsync(ActiveAssignment? active, Guid agent,
        IServerStreamWriter<CoordinatorMessage> output, string session, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        if (active is null)
        {
            var row = await connection.QuerySingleOrDefaultAsync<AssignmentRow>(new CommandDefinition("""
                SELECT a.id AS "AssignmentId", r.id AS "RunId", r.scenario_id AS "ScenarioId",
                    r.scenario_snapshot AS "Snapshot", g.external_id AS "AgentId", a.target_rps AS "AssignedRps",
                    r.created_at AS "CreatedAt"
                FROM agents g JOIN runs r ON g.reserved_run_id = r.id
                JOIN assignments a ON a.run_id = r.id AND a.agent_id = g.id
                WHERE g.id = @Agent AND a.state = 'assigned'
                """, new { Agent = agent }, cancellationToken: ct));
            if (row is null)
            {
                return null;
            }

            var snapshot = row.ToContract();
            active = new ActiveAssignment(row, snapshot);
            await output.WriteAsync(new CoordinatorMessage
            {
                SessionId = session,
                CommandId = active.PrepareId,
                Prepare = new PrepareAssignment
                {
                    RunId = active.RunId,
                    AssignmentId = active.AssignmentId,
                    Snapshot = snapshot,
                    AssignedRps = (uint)row.AssignedRps,
                    PrepareDeadline = Timestamp.FromDateTime(row.CreatedAt.AddSeconds(5))
                }
            }, ct);
            return active;
        }

        var run = await connection.QuerySingleAsync<RunPhase>(new CommandDefinition("""
            SELECT state AS "State", scheduled_start_at AS "ScheduledStartAt", failure_reason AS "FailureReason"
            FROM runs WHERE id = @Id
            """, new { Id = active.Row.RunId }, cancellationToken: ct));
        if (run.State == "failed" && run.ScheduledStartAt is null)
        {
            throw new AssignmentException(FailureReason.PreparationRejected);
        }

        if (!active.Ready && DateTime.UtcNow >= active.Row.CreatedAt.AddSeconds(5))
        {
            throw new AssignmentException(FailureReason.PreparationTimeout);
        }

        if (active.FinishDeadline is DateTime deadline && DateTime.UtcNow >= deadline)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "Assignment did not finish"));
        }

        if (!active.Ready || active.StopSent)
        {
            return active;
        }

        if (run.ScheduledStartAt is not DateTime start)
        {
            return active;
        }

        if (run.State == "stopping")
        {
            await SendStopAsync(active, output, session,
                run.FailureReason is null ? StopReason.UserRequest : StopReason.RunFailed, ct);
        }
        else if (active.Lease == 0)
        {
            await StartAsync(active, output, session, start, ct);
        }
        else if (active.Lease > 0 && Stopwatch.GetElapsedTime(active.RenewedAt) >= TimeSpan.FromSeconds(1))
        {
            var expires = DateTime.UtcNow.AddSeconds(5);
            await PersistLeaseAsync(active, expires, ct);
            await output.WriteAsync(new CoordinatorMessage
            {
                SessionId = session,
                CommandId = Guid.NewGuid().ToString(),
                RenewLease = new RenewLease
                {
                    RunId = active.RunId,
                    AssignmentId = active.AssignmentId,
                    ExpiresAt = Timestamp.FromDateTime(expires),
                    LeaseSequence = ++active.Lease
                }
            }, ct);
        }

        return active;
    }

    /// <summary>Принимает только события текущего назначения, завершая его по подтверждению агента.</summary>
    private async Task<bool> HandleAsync(ActiveAssignment active, AgentMessage message, CancellationToken ct)
    {
        if (message.Ready is { } ready && active.Matches(ready.RunId, ready.AssignmentId) &&
            ready.PrepareCommandId == active.PrepareId && !active.Ready)
        {
            await PrepareBarrierAsync(active, ct);
            active.Ready = true;
        }
        else if (message.Started is { ActualStartAt: not null } started &&
            active.Matches(started.RunId, started.AssignmentId) && active.Lease > 0)
        {
            await using var connection = await db.OpenConnectionAsync(ct);
            await connection.ExecuteAsync(new CommandDefinition("""
                UPDATE runs SET state = 'running' WHERE id = @Run AND state = 'pending';
                UPDATE assignments SET state = 'running', actual_start_at = COALESCE(actual_start_at, @Start)
                WHERE id = @Assignment;
                """, new { Run = active.Row.RunId, Assignment = active.Row.AssignmentId, Start = started.ActualStartAt.ToDateTime() },
                cancellationToken: ct));
        }
        else if (message.Finished is { } finished && active.Matches(finished.RunId, finished.AssignmentId) &&
            finished.FinishedAt is not null && finished.GenerationStoppedAt is not null && (active.Lease > 0 || active.StopSent) &&
            finished.State is AssignmentState.Completed or AssignmentState.Stopped or AssignmentState.Failed)
        {
            await FinishAsync(active, finished, ct);
            return true;
        }
        else if (message.Rejected is { } rejected && active.Matches(rejected.RunId, rejected.AssignmentId))
        {
            throw new AssignmentException(active.Lease == 0 ? FailureReason.PreparationRejected : FailureReason.ProtocolViolation);
        }

        return false;
    }

    /// <summary>Последний готовый агент сохраняет общий манифест и открывает барьер в одной транзакции Control API.</summary>
    private async Task PrepareBarrierAsync(ActiveAssignment active, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        CommandDefinition Command(string sql, object args) => new(sql, args, tx, cancellationToken: ct);
        var run = await connection.QuerySingleAsync<RunPhase>(Command("""
            SELECT state AS "State", scheduled_start_at AS "ScheduledStartAt", failure_reason AS "FailureReason"
            FROM runs WHERE id = @Run FOR UPDATE
            """, new { Run = active.Row.RunId }));
        if (run.State == "failed")
        {
            throw new AssignmentException(FailureReason.PreparationRejected);
        }

        if (DateTime.UtcNow >= active.Row.CreatedAt.AddSeconds(5))
        {
            throw new AssignmentException(FailureReason.PreparationTimeout);
        }

        await connection.ExecuteAsync(Command("UPDATE assignments SET state = 'ready' WHERE id = @Id",
            new { Id = active.Row.AssignmentId }));
        var assignments = (await connection.QueryAsync<PlannedAssignment>(Command("""
            SELECT a.id AS "AssignmentId", g.external_id AS "AgentId", a.target_rps AS "AssignedRps", a.state AS "State"
            FROM assignments a JOIN agents g ON g.id = a.agent_id WHERE a.run_id = @Run
            ORDER BY g.external_id COLLATE "C"
            """, new { Run = active.Row.RunId }))).ToArray();
        if (assignments.Any(item => item.State != "ready"))
        {
            await tx.CommitAsync(ct);
            return;
        }

        var start = DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()).UtcDateTime.AddSeconds(6);
        var snapshot = active.Snapshot;
        var manifest = new RunManifest
        {
            SchemaVersion = 1,
            RunId = active.RunId,
            Snapshot = snapshot,
            StartAt = Timestamp.FromDateTime(start),
            ResultDeadline = Timestamp.FromDateTime(start.AddMilliseconds(snapshot.DurationMs + snapshot.DrainTimeoutMs + 30000)),
            Assignments = { assignments.Select(item => new ExpectedAssignment
            {
                AssignmentId = item.AssignmentId.ToString(),
                AgentId = item.AgentId,
                AssignedRps = (uint)item.AssignedRps,
                PlannedRequests = ((ulong)item.AssignedRps * snapshot.DurationMs + 999) / 1000
            }) }
        };
        try
        {
            var ack = await results.PutRunManifestAsync(manifest, deadline: DateTime.UtcNow.AddSeconds(2), cancellationToken: ct);
            if (ack.RunId != active.RunId)
            {
                throw new AssignmentException(FailureReason.InternalError);
            }
        }
        catch (RpcException exception) when (!ct.IsCancellationRequested)
        {
            logger.LogWarning("Manifest not acknowledged: {RunId} {AssignmentId} {AgentId} {Status}",
                active.RunId, active.AssignmentId, active.Row.AgentId, exception.StatusCode);
            throw new AssignmentException(FailureReason.InternalError);
        }

        await connection.ExecuteAsync(Command("UPDATE runs SET scheduled_start_at = @Start WHERE id = @Run",
            new { Start = start, Run = active.Row.RunId }));
        await tx.CommitAsync(ct);
    }

    /// <summary>Отправляет общий UTC-старт с действующим разрешением на генерацию.</summary>
    private async Task StartAsync(ActiveAssignment active, IServerStreamWriter<CoordinatorMessage> output,
        string session, DateTime start, CancellationToken ct)
    {
        if (DateTime.UtcNow >= start)
        {
            throw new AssignmentException(FailureReason.InternalError);
        }

        var expires = start.AddSeconds(5);
        active.FinishDeadline = start.AddMilliseconds(active.Snapshot.DurationMs + active.Snapshot.DrainTimeoutMs + 32000);
        await PersistLeaseAsync(active, expires, ct);
        active.Lease = 1;
        active.RenewedAt = Stopwatch.GetTimestamp();
        await output.WriteAsync(new CoordinatorMessage
        {
            SessionId = session,
            CommandId = Guid.NewGuid().ToString(),
            Start = new StartAssignment
            {
                RunId = active.RunId,
                AssignmentId = active.AssignmentId,
                StartAt = Timestamp.FromDateTime(start),
                LeaseExpiresAt = Timestamp.FromDateTime(expires),
                LeaseSequence = active.Lease
            }
        }, ct);
    }

    /// <summary>Отправляет остановку один раз по упорядоченному потоку.</summary>
    private static async Task SendStopAsync(ActiveAssignment active, IServerStreamWriter<CoordinatorMessage> output,
        string session, StopReason reason, CancellationToken ct)
    {
        await output.WriteAsync(new CoordinatorMessage
        {
            SessionId = session,
            CommandId = Guid.NewGuid().ToString(),
            Stop = new StopAssignment { RunId = active.RunId, AssignmentId = active.AssignmentId, Reason = reason }
        }, ct);
        active.StopSent = true;
        active.FinishDeadline = DateTime.UtcNow.AddMilliseconds(active.Snapshot.DrainTimeoutMs + 32000);
    }

    /// <summary>Сохраняет верхнюю границу аренды до отправки разрешения агенту.</summary>
    private async Task PersistLeaseAsync(ActiveAssignment active, DateTime expires, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition("""
            UPDATE assignments SET safe_after = GREATEST(safe_after, @SafeAfter) WHERE id = @Id
            """, new { Id = active.Row.AssignmentId, SafeAfter = expires.AddMilliseconds(active.Snapshot.DrainTimeoutMs + 100) },
            cancellationToken: ct));
        active.RenewedAt = Stopwatch.GetTimestamp();
    }

    /// <summary>Фиксирует результат назначения и освобождает только завершившего работу агента.</summary>
    private async Task FinishAsync(ActiveAssignment active, AssignmentFinished finished, CancellationToken ct)
    {
        var state = finished.State switch
        {
            AssignmentState.Completed => "completed",
            AssignmentState.Stopped => "cancelled",
            _ => "failed"
        };
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        await LockRunAsync(connection, tx, active.Row.RunId, ct);
        await connection.ExecuteAsync(new CommandDefinition("""
            UPDATE assignments SET state = @State, safe_after = NULL, finished_at = @Finished,
                generation_stopped_at = @GenerationStopped WHERE id = @Assignment;
            UPDATE agents SET reserved_run_id = NULL, state = 'ready'
            WHERE id = (SELECT agent_id FROM assignments WHERE id = @Assignment) AND reserved_run_id = @Run;
            UPDATE runs SET state = 'stopping', failure_reason = COALESCE(failure_reason, @Failure)
            WHERE id = @Run AND @Failure IS NOT NULL;
            """, new
        {
            State = state,
            Run = active.Row.RunId,
            Assignment = active.Row.AssignmentId,
            Finished = finished.FinishedAt.ToDateTime(),
            GenerationStopped = finished.GenerationStoppedAt.ToDateTime(),
            Failure = state == "failed" ? (finished.FailureReason == FailureReason.Unspecified
                ? FailureReason.InternalError : finished.FailureReason).ToString() : null
        }, tx, cancellationToken: ct));
        var terminal = await FinishRunAsync(connection, tx, active.Row.RunId, ct);
        await tx.CommitAsync(ct);
        await PublishFinalizationAsync(terminal, ct);
    }

    /// <summary>Снимает резерв отключившегося потока и останавливает остальных участников.</summary>
    private async Task DisconnectAsync(Guid agent, FailureReason reason, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition("SELECT pg_advisory_xact_lock(71294022)",
            transaction: tx, cancellationToken: ct));
        var run = await connection.QuerySingleAsync<Guid?>(new CommandDefinition(
            "SELECT reserved_run_id FROM agents WHERE id = @Id", new { Id = agent }, tx, cancellationToken: ct));
        RunFinalization? terminal = null;
        if (run is Guid runId)
        {
            await LockRunAsync(connection, tx, runId, ct);
            await connection.ExecuteAsync(new CommandDefinition("""
                UPDATE assignments SET state = 'failed', finished_at = now() WHERE run_id = @Run AND agent_id = @Agent;
                UPDATE runs SET state = CASE WHEN scheduled_start_at IS NULL THEN 'failed' ELSE 'stopping' END,
                    failure_reason = COALESCE(failure_reason, @Reason) WHERE id = @Run;
                """, new { Run = runId, Agent = agent, Reason = reason.ToString() }, tx, cancellationToken: ct));
            terminal = await FinishRunAsync(connection, tx, runId, ct);
        }

        await connection.ExecuteAsync(new CommandDefinition("""
            UPDATE agents SET state = 'offline', reserved_run_id = NULL WHERE id = @Id
            """, new { Id = agent }, tx, cancellationToken: ct));
        await tx.CommitAsync(ct);
        await PublishFinalizationAsync(terminal, ct);
    }

    /// <summary>Сериализует переходы барьера, завершения и отключения одного запуска.</summary>
    private static Task LockRunAsync(NpgsqlConnection connection, NpgsqlTransaction tx, Guid run, CancellationToken ct) =>
        connection.ExecuteAsync(new CommandDefinition("SELECT id FROM runs WHERE id = @Run FOR UPDATE",
            new { Run = run }, tx, cancellationToken: ct));

    /// <summary>Завершает запуск после перехода всех назначений в терминальное состояние.</summary>
    private static async Task<RunFinalization?> FinishRunAsync(NpgsqlConnection connection, NpgsqlTransaction tx,
        Guid run, CancellationToken ct)
    {
        var row = await connection.QuerySingleOrDefaultAsync<FinalRun>(new CommandDefinition("""
            UPDATE runs r SET state = CASE
                WHEN failure_reason IS NOT NULL THEN 'failed'
                WHEN EXISTS (SELECT 1 FROM assignments WHERE run_id = r.id AND state = 'cancelled') THEN 'cancelled'
                ELSE 'completed' END
            WHERE id = @Run AND scheduled_start_at IS NOT NULL AND state IN ('pending','running','stopping')
                AND NOT EXISTS (SELECT 1 FROM assignments WHERE run_id = r.id AND state IN ('assigned','ready','running'))
            RETURNING state AS "State", failure_reason AS "FailureReason",
                (SELECT max(finished_at) FROM assignments WHERE run_id = r.id) AS "FinishedAt",
                (SELECT max(generation_stopped_at) FROM assignments WHERE run_id = r.id) AS "GenerationStoppedAt"
            """, new { Run = run }, tx, cancellationToken: ct));
        if (row is null)
        {
            return null;
        }

        return new RunFinalization
        {
            RunId = run.ToString(),
            State = row.State switch { "failed" => RunState.Failed, "cancelled" => RunState.Stopped, _ => RunState.Completed },
            FailureReason = Enum.TryParse<FailureReason>(row.FailureReason, out var reason) ? reason : FailureReason.Unspecified,
            FinishedAt = Timestamp.FromDateTime(row.FinishedAt),
            GenerationStoppedAt = row.GenerationStoppedAt is DateTime stopped ? Timestamp.FromDateTime(stopped) : null
        };
    }

    /// <summary>Передаёт терминальное состояние в Results Service с ограниченным ожиданием.</summary>
    private async Task PublishFinalizationAsync(RunFinalization? terminal, CancellationToken ct)
    {
        if (terminal is null)
        {
            return;
        }

        try
        {
            await results.FinalizeRunAsync(terminal, deadline: DateTime.UtcNow.AddSeconds(2), cancellationToken: ct);
        }
        catch (RpcException exception)
        {
            logger.LogWarning("Finalization not acknowledged: {RunId} {Status}", terminal.RunId, exception.StatusCode);
        }
    }

    /// <summary>Хранит состояние одного назначения в пределах текущего потока.</summary>
    private sealed class ActiveAssignment(AssignmentRow row, ScenarioSnapshot snapshot)
    {
        public AssignmentRow Row { get; } = row;
        public ScenarioSnapshot Snapshot { get; } = snapshot;
        public string RunId { get; } = row.RunId.ToString();
        public string AssignmentId { get; } = row.AssignmentId.ToString();
        public string PrepareId { get; } = Guid.NewGuid().ToString();
        public long RenewedAt { get; set; }
        public ulong Lease { get; set; }
        public bool Ready { get; set; }
        public bool StopSent { get; set; }
        public DateTime? FinishDeadline { get; set; }

        /// <summary>Проверяет принадлежность входящего события текущему назначению.</summary>
        public bool Matches(string run, string assignment) => run == RunId && assignment == AssignmentId;
    }

    /// <summary>Читает исходный сохранённый снимок без обращения к изменяемому сценарию.</summary>
    private sealed record AssignmentRow(Guid AssignmentId, Guid RunId, Guid ScenarioId, string Snapshot, string AgentId,
        int AssignedRps, DateTime CreatedAt)
    {
        /// <summary>Переводит параметры REST в согласованные единицы протокола.</summary>
        public ScenarioSnapshot ToContract()
        {
            var scenario = JsonSerializer.Deserialize<ScenarioRequest>(Snapshot,
                new JsonSerializerOptions(JsonSerializerDefaults.Web))!;
            var request = new HttpRequestSpec { Method = scenario.Method, Url = scenario.Url };
            if (scenario.Body is string body)
            {
                request.Body = ByteString.CopyFromUtf8(body);
            }

            foreach (var header in scenario.Headers!.OrderBy(header => header.Key, StringComparer.Ordinal))
            {
                request.Headers.Add(new HttpHeader { Name = header.Key, Values = { header.Value } });
            }

            return new ScenarioSnapshot
            {
                ScenarioId = ScenarioId.ToString(),
                Revision = 1,
                Request = request,
                TotalRps = (uint)scenario.TargetRps,
                DurationMs = (uint)scenario.DurationSeconds * 1000,
                RequestTimeoutMs = (uint)scenario.RequestTimeoutMs,
                MaxConcurrencyPerAgent = (uint)scenario.ConcurrencyLimit,
                MaxResponseBodyBytes = 1048576,
                DrainTimeoutMs = 2000
            };
        }
    }

    /// <summary>Хранит состояние барьера, наблюдаемое всеми потоками одного запуска.</summary>
    private sealed record RunPhase(string State, DateTime? ScheduledStartAt, string? FailureReason);

    /// <summary>Содержит параметры назначения для общего манифеста.</summary>
    private sealed record PlannedAssignment(Guid AssignmentId, string AgentId, int AssignedRps, string State);

    /// <summary>Хранит терминальные метаданные по всем назначениям.</summary>
    private sealed record FinalRun(string State, string? FailureReason, DateTime FinishedAt, DateTime? GenerationStoppedAt);

    /// <summary>Передаёт причину прекращения работы назначения в очистку сессии.</summary>
    private sealed class AssignmentException(FailureReason reason) : Exception
    {
        public FailureReason Reason { get; } = reason;
    }
}
