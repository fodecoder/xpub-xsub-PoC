using System.Globalization;
using Microsoft.Data.Sqlite;
using OrderEvents.Contracts;

namespace OrderEvents.Messaging;

public enum ProcessingOutcome
{
    Processed,
    Duplicate,
}

/// <summary>
/// Per-consumer SQLite database holding the dedup table and the handler's side effects.
/// Effectively-once side effects (docs/adr/0012): dedup check, side effect and dedup insert run in
/// one transaction, and the message is acked only AFTER the commit. A crash after commit but before
/// the ack causes a redelivery that the dedup check turns into a no-op; a crash before commit rolls
/// everything back and the redelivery processes the event for the first time.
/// </summary>
public sealed class SqliteConsumerStore
{
    private readonly string _connectionString;

    public SqliteConsumerStore(string databasePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        DatabasePath = databasePath;
        _connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = databasePath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = true,
        }.ToString();
    }

    public string DatabasePath { get; }

    /// <summary><c>%ROOT%\data\&lt;service&gt;\&lt;consumer&gt;.db</c>.</summary>
    public static string PathFor(string serviceName, string consumerName) =>
        Path.Combine(Deployment.DataDirectory(serviceName), consumerName + ".db");

    public async Task InitializeAsync(IEventHandler handler, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(handler);
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(DatabasePath))!);
        var connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using (connection.ConfigureAwait(false))
        {
            // WAL is persistent in the file; readers (support tools) do not block the consumer.
            await ExecuteAsync(connection, null, "PRAGMA journal_mode=WAL;", cancellationToken).ConfigureAwait(false);
            var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await using (transaction.ConfigureAwait(false))
            {
                await ExecuteAsync(
                    connection,
                    transaction,
                    """
                    CREATE TABLE IF NOT EXISTS processed_messages (
                        message_id     TEXT NOT NULL PRIMARY KEY,
                        event_type     TEXT NOT NULL,
                        correlation_id TEXT NULL,
                        delivery_count INTEGER NOT NULL,
                        processed_at   TEXT NOT NULL
                    );
                    """,
                    cancellationToken).ConfigureAwait(false);
                await handler.EnsureSchemaAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="handle"/> exactly once per MessageId. On exception the transaction is
    /// rolled back (no side effect, no dedup row) and the exception propagates.
    /// </summary>
    public async Task<ProcessingOutcome> ProcessAsync(
        string consumerName,
        IncomingEvent incoming,
        Func<EventContext, CancellationToken, Task> handle,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(incoming);
        ArgumentNullException.ThrowIfNull(handle);
        ArgumentNullException.ThrowIfNull(timeProvider);

        var connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using (connection.ConfigureAwait(false))
        {
            // Not deferred: the transaction starts now instead of upgrading from read to write later,
            // which can fail with SQLITE_BUSY mid-way if another writer holds the file.
            var transaction = connection.BeginTransaction(deferred: false);
            await using (transaction.ConfigureAwait(false))
            {
                using (var exists = connection.CreateCommand())
                {
                    exists.Transaction = transaction;
                    exists.CommandText = "SELECT 1 FROM processed_messages WHERE message_id = $id;";
                    exists.Parameters.AddWithValue("$id", incoming.MessageId);
                    if (await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null)
                    {
                        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                        return ProcessingOutcome.Duplicate;
                    }
                }

                await handle(new EventContext(consumerName, incoming, connection, transaction), cancellationToken).ConfigureAwait(false);

                using (var insert = connection.CreateCommand())
                {
                    insert.Transaction = transaction;
                    insert.CommandText =
                        "INSERT INTO processed_messages (message_id, event_type, correlation_id, delivery_count, processed_at) " +
                        "VALUES ($id, $type, $correlation, $count, $at);";
                    insert.Parameters.AddWithValue("$id", incoming.MessageId);
                    insert.Parameters.AddWithValue("$type", incoming.EventType);
                    insert.Parameters.AddWithValue("$correlation", (object?)incoming.CorrelationId ?? DBNull.Value);
                    insert.Parameters.AddWithValue("$count", incoming.DeliveryCount);
                    insert.Parameters.AddWithValue("$at", timeProvider.GetUtcNow().ToString("O", CultureInfo.InvariantCulture));
                    await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return ProcessingOutcome.Processed;
            }
        }
    }

    public async Task<bool> IsProcessedAsync(string messageId, CancellationToken cancellationToken)
    {
        var connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using (connection.ConfigureAwait(false))
        {
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT 1 FROM processed_messages WHERE message_id = $id;";
            command.Parameters.AddWithValue("$id", messageId);
            return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null;
        }
    }

    private async Task<SqliteConnection> OpenAsync(CancellationToken cancellationToken)
    {
        var connection = new SqliteConnection(_connectionString);
        try
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

            // In WAL mode synchronous=NORMAL may lose the last commits on power loss; the message
            // would already be acked, so the side effect would be lost. FULL makes commit durable.
            await ExecuteAsync(connection, null, "PRAGMA synchronous=FULL;", cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static async Task ExecuteAsync(SqliteConnection connection, SqliteTransaction? transaction, string sql, CancellationToken cancellationToken)
    {
        using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
