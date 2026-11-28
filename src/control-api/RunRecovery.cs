using Dapper;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using LatencyStorm.Contracts.V1;
using Npgsql;

/// <summary>Восстанавливает состояние запусков и доставляет сохранённую финализацию в Results Service.</summary>
sealed class RunRecovery(NpgsqlDataSource db, AgentSessions sessions, ResultsIngestion.ResultsIngestionClient results,
    ILogger<RunRecovery> logger) : BackgroundService
{
    /// <summary>Обслуживает ограниченную порцию финализаций за цикл после применения миграций.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        do
        {
            try
            {
                if (!sessions.Initialized)
                {
                    await RecoverAsync(stoppingToken);
                    sessions.Initialized = true;
                }

                await DeliverAsync(stoppingToken);
            }
            catch (NpgsqlException exception) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning("Run recovery database unavailable: {ErrorType}", exception.GetType().Name);
            }
        } while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    /// <summary>Помечает прерванные запуски и сохраняет границы прежних аренд до их истечения.</summary>
    private async Task RecoverAsync(CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition("SELECT pg_advisory_xact_lock(71294022)",
            transaction: tx, cancellationToken: ct));
        var rows = await connection.QueryAsync<InterruptedRun>(new CommandDefinition("""
            UPDATE runs SET state = 'failed', failure_reason = 'CoordinatorRestarted'
            WHERE state IN ('pending','running','stopping')
            RETURNING id AS "Id", scheduled_start_at AS "ScheduledStartAt", clock_timestamp() AS "FinishedAt",
                EXISTS (SELECT 1 FROM assignments WHERE run_id = runs.id AND measurements_lost) AS "MeasurementsLost"
            """, transaction: tx, cancellationToken: ct));
        foreach (var row in rows)
        {
            await connection.ExecuteAsync(new CommandDefinition("""
                UPDATE assignments SET state = 'failed' WHERE run_id = @Id AND state IN ('assigned','ready','running')
                """, new { row.Id }, tx, cancellationToken: ct));
            if (row.ScheduledStartAt is not null)
            {
                await EnqueueAsync(connection, tx, new RunFinalization
                {
                    RunId = row.Id.ToString(),
                    State = RunState.Failed,
                    FailureReason = FailureReason.CoordinatorRestarted,
                    FinishedAt = Timestamp.FromDateTime(row.FinishedAt),
                    MeasurementsLost = row.MeasurementsLost
                }, ct);
            }
        }

        await connection.ExecuteAsync(new CommandDefinition("UPDATE agents SET state = 'offline', reserved_run_id = NULL",
            transaction: tx, cancellationToken: ct));
        await tx.CommitAsync(ct);
    }

    /// <summary>Сохраняет неизменяемое сообщение в транзакции завершения запуска.</summary>
    public static Task EnqueueAsync(NpgsqlConnection connection, NpgsqlTransaction tx, RunFinalization finalization,
        CancellationToken ct) => connection.ExecuteAsync(new CommandDefinition("""
        INSERT INTO pending_finalizations (run_id, payload) VALUES (@Id, CAST(@Payload AS jsonb))
        """, new { Id = Guid.Parse(finalization.RunId), Payload = JsonFormatter.Default.Format(finalization) }, tx,
        cancellationToken: ct));

    /// <summary>Повторяет отправку с паузой и удаляет запись только после подтверждения.</summary>
    private async Task DeliverAsync(CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        var pending = await connection.QueryAsync<PendingFinalization>(new CommandDefinition("""
            SELECT run_id AS "Id", payload::text AS "Payload" FROM pending_finalizations
            WHERE retry_at <= now() ORDER BY retry_at LIMIT 16
            """, cancellationToken: ct));
        foreach (var item in pending)
        {
            var payload = JsonParser.Default.Parse<RunFinalization>(item.Payload);
            try
            {
                var ack = await results.FinalizeRunAsync(payload, deadline: DateTime.UtcNow.AddSeconds(2), cancellationToken: ct);
                if (ack.RunId != payload.RunId)
                {
                    throw new RpcException(new Status(StatusCode.FailedPrecondition, "Wrong finalization acknowledgement"));
                }

                await connection.ExecuteAsync(new CommandDefinition("DELETE FROM pending_finalizations WHERE run_id = @Id",
                    new { item.Id }, cancellationToken: ct));
            }
            catch (RpcException exception) when (!ct.IsCancellationRequested)
            {
                await connection.ExecuteAsync(new CommandDefinition("""
                    UPDATE pending_finalizations SET retry_at = now() + interval '5 seconds' WHERE run_id = @Id
                    """, new { item.Id }, cancellationToken: ct));
                logger.LogWarning("Finalization not acknowledged: {RunId} {Status}", item.Id, exception.StatusCode);
            }
        }
    }

    /// <summary>Хранит идентификатор и время прерывания при восстановлении.</summary>
    private sealed record InterruptedRun(Guid Id, DateTime? ScheduledStartAt, DateTime FinishedAt, bool MeasurementsLost);

    /// <summary>Хранит сохранённое сообщение до подтверждения Results Service.</summary>
    private sealed record PendingFinalization(Guid Id, string Payload);
}
