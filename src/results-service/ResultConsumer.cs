using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using LatencyStorm.ServiceDefaults;
using Npgsql;

/// <summary>Читает пакеты по порядку и подтверждает offset только после записи результата или карантина.</summary>
sealed class ResultConsumer(ReportStore store, IConfiguration configuration, ILogger<ResultConsumer> logger,
    IngestionMetrics metrics) : BackgroundService
{
    /// <summary>После временного сбоя возобновляет чтение с подтверждённого offset.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
            {
                BootstrapServers = configuration["KAFKA_BROKERS"],
                GroupId = "latencystorm-results-v1",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false,
                SocketTimeoutMs = 5000
            }).Build();
            try
            {
                consumer.Subscribe("latencystorm.results.v1");
                while (!stoppingToken.IsCancellationRequested)
                {
                    var record = consumer.Consume(stoppingToken);
                    var started = Stopwatch.GetTimestamp();
                    await store.SaveAsync(record, stoppingToken);
                    consumer.Commit(record);
                    metrics.Record(Stopwatch.GetElapsedTime(started));
                }
            }
            catch (Exception exception) when (exception is KafkaException or NpgsqlException or TimeoutException)
            {
                metrics.RecordFailure();
                logger.LogWarning("Ingestion will retry: {ErrorType}", exception.GetType().Name);
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
            finally
            {
                consumer.Close();
            }
        }
    }
}

/// <summary>Хранит счётчики подтверждённой обработки и сбоев цикла чтения.</summary>
sealed class IngestionMetrics
{
    private readonly object gate = new();
    private long count;
    private double seconds;
    private long failures;

    /// <summary>Учитывает время от получения записи до подтверждения offset.</summary>
    public void Record(TimeSpan elapsed)
    {
        lock (gate)
        {
            count++;
            seconds += elapsed.TotalSeconds;
        }
    }

    /// <summary>Учитывает сбой, после которого consumer повторяет чтение.</summary>
    public void RecordFailure() => Interlocked.Increment(ref failures);

    /// <summary>Экспортирует согласованную пару счётчиков длительности и числа записей.</summary>
    public void Write(StringBuilder buffer)
    {
        long countSnapshot;
        double secondsSnapshot;
        lock (gate)
        {
            countSnapshot = count;
            secondsSnapshot = seconds;
        }

        MetricsEndpoint.Write(buffer, "latencystorm_results_processed_total", "counter", countSnapshot);
        MetricsEndpoint.Write(buffer, "latencystorm_results_processing_seconds_total", "counter", secondsSnapshot);
        MetricsEndpoint.Write(buffer, "latencystorm_results_ingestion_errors_total", "counter", Interlocked.Read(ref failures));
    }
}
