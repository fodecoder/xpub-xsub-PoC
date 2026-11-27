using Microsoft.Data.Sqlite;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.Messaging.UnitTests;

public sealed class SqliteConsumerStoreTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "oe-store-" + Guid.NewGuid().ToString("N"));
    private readonly SqliteConsumerStore _store;
    private readonly SideEffectHandler _handler = new();

    public SqliteConsumerStoreTests()
    {
        _store = new SqliteConsumerStore(Path.Combine(_directory, "billing.db"));
    }

    [Fact]
    public async Task Initialize_is_idempotent_and_enables_wal()
    {
        await _store.InitializeAsync(_handler, TestContext.Current.CancellationToken);
        await _store.InitializeAsync(_handler, TestContext.Current.CancellationToken);

        Assert.Equal("wal", await ScalarAsync<string>("PRAGMA journal_mode;"));
    }

    [Fact]
    public async Task Same_message_id_produces_one_side_effect()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);
        var incoming = NewEvent();

        var first = await _store.ProcessAsync("billing", incoming, _handler.HandleAsync, TimeProvider.System, ct);
        var second = await _store.ProcessAsync("billing", incoming, _handler.HandleAsync, TimeProvider.System, ct);

        Assert.Equal(ProcessingOutcome.Processed, first);
        Assert.Equal(ProcessingOutcome.Duplicate, second);
        Assert.Equal(1, _handler.Calls);
        Assert.Equal(1L, await ScalarAsync<long>("SELECT COUNT(*) FROM side_effects;"));
        Assert.True(await _store.IsProcessedAsync(incoming.MessageId, ct));
    }

    [Fact]
    public async Task Handler_failure_rolls_back_side_effect_and_dedup_row()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);
        var incoming = NewEvent();
        _handler.FailAfterWrite = true;

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => _store.ProcessAsync("billing", incoming, _handler.HandleAsync, TimeProvider.System, ct));

        Assert.Equal(0L, await ScalarAsync<long>("SELECT COUNT(*) FROM side_effects;"));
        Assert.False(await _store.IsProcessedAsync(incoming.MessageId, ct));

        _handler.FailAfterWrite = false;
        Assert.Equal(ProcessingOutcome.Processed, await _store.ProcessAsync("billing", incoming, _handler.HandleAsync, TimeProvider.System, ct));
        Assert.Equal(1L, await ScalarAsync<long>("SELECT COUNT(*) FROM side_effects;"));
    }

    [Fact]
    public async Task Different_message_ids_are_processed_independently()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);

        for (var i = 0; i < 5; i++)
        {
            await _store.ProcessAsync("billing", NewEvent(), _handler.HandleAsync, TimeProvider.System, ct);
        }

        Assert.Equal(5L, await ScalarAsync<long>("SELECT COUNT(*) FROM processed_messages;"));
    }

    private static IncomingEvent NewEvent() => new(
        Guid.CreateVersion7().ToString("D"),
        "corr",
        EventTypes.OrderCreated,
        new OrderCreated(Guid.CreateVersion7(), "C-1", 10m, "EUR", DateTimeOffset.UnixEpoch),
        0,
        null);

    private async Task<T> ScalarAsync<T>(string sql)
    {
        await using var connection = new SqliteConnection("Data Source=" + _store.DatabasePath);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return (T)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            Directory.Delete(_directory, recursive: true);
        }
        catch (IOException)
        {
            // Best effort: a leftover temp folder must not fail the test run.
        }
    }

    private sealed class SideEffectHandler : IEventHandler
    {
        public int Calls { get; private set; }

        public bool FailAfterWrite { get; set; }

        public async Task EnsureSchemaAsync(SqliteConnection connection, SqliteTransaction transaction, CancellationToken cancellationToken)
        {
            await using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "CREATE TABLE IF NOT EXISTS side_effects (message_id TEXT NOT NULL);";
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        public async Task HandleAsync(EventContext context, CancellationToken cancellationToken)
        {
            Calls++;
            await using var command = context.CreateCommand("INSERT INTO side_effects (message_id) VALUES ($id);");
            command.Parameters.AddWithValue("$id", context.MessageId);
            await command.ExecuteNonQueryAsync(cancellationToken);
            if (FailAfterWrite)
            {
                throw new InvalidOperationException("simulated failure after the side effect was written");
            }
        }
    }
}
