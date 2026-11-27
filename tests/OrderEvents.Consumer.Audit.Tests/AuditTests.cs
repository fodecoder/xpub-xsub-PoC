using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using OrderEvents.Consumer.Audit;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.Consumer.Audit.Tests;

public sealed record UnregisteredEvent(Guid OrderId) : IOrderEvent;

public sealed class AuditTests : IDisposable
{
    private static readonly DateTimeOffset Now = new(2026, 11, 26, 10, 0, 0, TimeSpan.Zero);

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "oe-audit-" + Guid.NewGuid().ToString("N"));
    private readonly string _databasePath;
    private readonly SqliteConsumerStore _store;
    private readonly FakeTimeProvider _time = new(Now);
    private readonly AuditHandler _handler;

    public AuditTests()
    {
        _databasePath = Path.Combine(_directory, "audit.db");
        _store = new SqliteConsumerStore(_databasePath);
        _handler = new AuditHandler(_time, NullLogger<AuditHandler>.Instance);
    }

    [Fact]
    public async Task Every_event_type_is_recorded_with_metadata_and_payload()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);
        var created = new OrderCreated(Guid.NewGuid(), "C-1", 12.50m, "EUR", Now.AddMinutes(-1));
        var cancelled = new OrderCancelled(created.OrderId, "customer request", Now);
        var published = new DateTimeOffset(2026, 11, 26, 11, 0, 0, TimeSpan.FromHours(1));

        await ProcessAsync("m-1", EventTypes.OrderCreated, created, "corr-1", 0, published);
        _time.Advance(TimeSpan.FromSeconds(1));
        await ProcessAsync("m-2", EventTypes.OrderCancelled, cancelled, null, 2, null);

        var rows = await ReadRowsAsync();
        Assert.Equal(2, rows.Count);

        var first = rows[0];
        Assert.Equal("m-1", first.MessageId);
        Assert.Equal(EventTypes.OrderCreated, first.EventType);
        Assert.Equal(created.OrderId.ToString("D"), first.OrderId);
        Assert.Equal("corr-1", first.CorrelationId);
        Assert.Equal("2026-11-26T10:00:00.0000000+00:00", first.PublishedAt);
        Assert.Equal("2026-11-26T10:00:00.0000000+00:00", first.ReceivedAt);
        Assert.Equal(0L, first.DeliveryCount);
        Assert.Equal(created, EventJson.Deserialize(System.Text.Encoding.UTF8.GetBytes(first.PayloadJson), typeof(OrderCreated)));

        var second = rows[1];
        Assert.Equal(EventTypes.OrderCancelled, second.EventType);
        Assert.Null(second.CorrelationId);
        Assert.Null(second.PublishedAt);
        Assert.Equal("2026-11-26T10:00:01.0000000+00:00", second.ReceivedAt);
        Assert.Equal(2L, second.DeliveryCount);
        Assert.Equal(cancelled, EventJson.Deserialize(System.Text.Encoding.UTF8.GetBytes(second.PayloadJson), typeof(OrderCancelled)));
    }

    [Fact]
    public async Task Redelivered_message_id_is_recorded_once()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);
        var created = new OrderCreated(Guid.NewGuid(), "C-1", 1m, "EUR", Now);

        Assert.Equal(ProcessingOutcome.Processed, await ProcessAsync("m-1", EventTypes.OrderCreated, created, null, 0, null));
        Assert.Equal(ProcessingOutcome.Duplicate, await ProcessAsync("m-1", EventTypes.OrderCreated, created, null, 1, null));

        Assert.Single(await ReadRowsAsync());
    }

    [Fact]
    public async Task Event_without_serialization_metadata_is_permanent_and_leaves_no_row()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);

        await Assert.ThrowsAsync<PermanentMessageException>(
            () => ProcessAsync("m-x", "orderevents.unregistered.v1", new UnregisteredEvent(Guid.NewGuid()), null, 0, null));

        Assert.Empty(await ReadRowsAsync());
        Assert.False(await _store.IsProcessedAsync("m-x", ct));
    }

    [Fact]
    public async Task Report_prints_counts_per_type_and_last_message_ids()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);
        var orderId = Guid.NewGuid();
        await ProcessAsync("m-1", EventTypes.OrderCreated, new OrderCreated(orderId, "C", 1m, "EUR", Now), null, 0, null);
        _time.Advance(TimeSpan.FromHours(1));
        await ProcessAsync("m-2", EventTypes.OrderCreated, new OrderCreated(Guid.NewGuid(), "C", 1m, "EUR", Now), null, 1, null);
        await ProcessAsync("m-3", EventTypes.OrderCancelled, new OrderCancelled(orderId, "r", Now), null, 0, null);

        var (exit, output, _) = await RunReportAsync("--report", "--database", _databasePath, "--last", "2");

        Assert.Equal(AuditReport.ExitOk, exit);
        Assert.Contains("Total events: 3 (distinct orders: 2, redelivered: 1)", output, StringComparison.Ordinal);
        Assert.Matches(@"orderevents\.order-created\.v1\s+2", output);
        Assert.Matches(@"orderevents\.order-cancelled\.v1\s+1", output);
        Assert.Contains("| m-3 |", output, StringComparison.Ordinal);
        Assert.Contains("| m-2 |", output, StringComparison.Ordinal);
        Assert.DoesNotContain("| m-1 |", output, StringComparison.Ordinal);
        Assert.True(output.IndexOf("| m-3 |", StringComparison.Ordinal) < output.IndexOf("| m-2 |", StringComparison.Ordinal), "newest first");

        var (sinceExit, sinceOutput, _) = await RunReportAsync("--report", "--database=" + _databasePath, "--since", "2026-11-26T10:30:00Z");
        Assert.Equal(AuditReport.ExitOk, sinceExit);
        Assert.Contains("Total events: 2 ", sinceOutput, StringComparison.Ordinal);
        Assert.DoesNotContain("| m-1 |", sinceOutput, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Report_on_missing_database_fails_without_creating_it()
    {
        var (exit, _, error) = await RunReportAsync("--report", "--database", _databasePath);

        Assert.Equal(AuditReport.ExitDatabaseNotFound, exit);
        Assert.Contains("not found", error, StringComparison.Ordinal);
        Assert.False(File.Exists(_databasePath));
    }

    [Theory]
    [InlineData("--report", "--since", "yesterday")]
    [InlineData("--report", "--since")]
    [InlineData("--report", "--last", "-1")]
    [InlineData("--report", "--bogus")]
    public async Task Report_rejects_invalid_arguments(params string[] args)
    {
        var (exit, _, error) = await RunReportAsync(args);

        Assert.Equal(AuditReport.ExitInvalidArguments, exit);
        Assert.Contains("Usage:", error, StringComparison.Ordinal);
    }

    [Fact]
    public void Report_switch_is_detected_case_insensitively()
    {
        Assert.True(AuditReport.IsRequested(["--RabbitMq:AmqpPort=5677", "--REPORT"]));
        Assert.False(AuditReport.IsRequested(["--RabbitMq:AmqpPort=5677"]));
    }

    [Fact]
    public void Since_without_offset_is_utc()
    {
        Assert.True(AuditReport.TryParse(["--report", "--since", "2026-11-26T10:00:00"], out var options, out _));
        Assert.Equal(TimeSpan.Zero, options.Since!.Value.Offset);
        Assert.Equal(10, options.Since.Value.Hour);
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            Directory.Delete(_directory, recursive: true);
        }
        catch (DirectoryNotFoundException)
        {
            // Nothing was created (e.g. report on a missing database).
        }
    }

    private Task<ProcessingOutcome> ProcessAsync(
        string messageId, string eventType, IOrderEvent orderEvent, string? correlationId, long deliveryCount, DateTimeOffset? timestamp) =>
        _store.ProcessAsync(
            ConsumerNames.Audit,
            new IncomingEvent(messageId, correlationId, eventType, orderEvent, deliveryCount, timestamp),
            _handler.HandleAsync,
            _time,
            TestContext.Current.CancellationToken);

    private static async Task<(int Exit, string Output, string Error)> RunReportAsync(params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var exit = await AuditReport.RunAsync(args, output, error, TestContext.Current.CancellationToken);
        return (exit, output.ToString(), error.ToString());
    }

    private async Task<List<AuditRow>> ReadRowsAsync()
    {
        await using var connection = new SqliteConnection("Data Source=" + _databasePath + ";Mode=ReadOnly;Pooling=False");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText =
            "SELECT message_id, event_type, order_id, correlation_id, published_at, received_at, delivery_count, payload_json " +
            "FROM audit_events ORDER BY rowid;";
        var rows = new List<AuditRow>();
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            rows.Add(new AuditRow(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetString(5),
                reader.GetInt64(6),
                reader.GetString(7)));
        }

        return rows;
    }

    private sealed record AuditRow(
        string MessageId,
        string EventType,
        string OrderId,
        string? CorrelationId,
        string? PublishedAt,
        string ReceivedAt,
        long DeliveryCount,
        string PayloadJson);
}
