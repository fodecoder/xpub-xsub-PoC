using System.Globalization;
using System.Text;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

namespace OrderEvents.Consumer.Audit;

/// <summary>
/// Records every delivered event, whatever its type, in <c>audit_events</c>. It only depends on
/// <see cref="IOrderEvent"/>, so a new event type added to Contracts is audited without changes here.
/// The table is the evidence used by crash tests: one row per published MessageId, no gaps, no duplicates.
/// </summary>
internal sealed class AuditHandler(TimeProvider timeProvider, ILogger<AuditHandler> logger) : IEventHandler
{
    public const string TableName = "audit_events";

    public async Task EnsureSchemaAsync(SqliteConnection connection, SqliteTransaction transaction, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText =
            """
            CREATE TABLE IF NOT EXISTS audit_events (
                message_id     TEXT NOT NULL PRIMARY KEY,
                event_type     TEXT NOT NULL,
                order_id       TEXT NOT NULL,
                correlation_id TEXT NULL,
                published_at   TEXT NULL,
                received_at    TEXT NOT NULL,
                delivery_count INTEGER NOT NULL,
                payload_json   TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS ix_audit_events_received_at ON audit_events (received_at);
            """;
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task HandleAsync(EventContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);

        string payload;
        try
        {
            payload = Encoding.UTF8.GetString(EventJson.Serialize(context.Event));
        }
        catch (Exception ex) when (ex is NotSupportedException or InvalidOperationException or JsonException)
        {
            // Not transient: the type has no serialization metadata in EventJsonContext, so every retry
            // would fail the same way.
            throw new PermanentMessageException(
                "Event " + context.Event.GetType().Name + " cannot be serialized with EventJsonContext.", ex);
        }

        var orderId = context.Event.OrderId.ToString("D");
        await using (var insert = context.CreateCommand(
            "INSERT INTO audit_events (message_id, event_type, order_id, correlation_id, published_at, received_at, delivery_count, payload_json) " +
            "VALUES ($id, $type, $order, $correlation, $published, $received, $count, $payload);"))
        {
            insert.Parameters.AddWithValue("$id", context.MessageId);
            insert.Parameters.AddWithValue("$type", context.EventType);
            insert.Parameters.AddWithValue("$order", orderId);
            insert.Parameters.AddWithValue("$correlation", (object?)context.CorrelationId ?? DBNull.Value);
            insert.Parameters.AddWithValue("$published", context.Timestamp is { } published ? FormatTimestamp(published) : DBNull.Value);
            insert.Parameters.AddWithValue("$received", FormatTimestamp(timeProvider.GetUtcNow()));
            insert.Parameters.AddWithValue("$count", context.DeliveryCount);
            insert.Parameters.AddWithValue("$payload", payload);
            await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        // Written inside the store transaction: if the commit fails the message is redelivered and
        // this line appears again with a higher DeliveryCount.
        if (logger.IsEnabled(LogLevel.Information))
        {
            logger.LogInformation(
                "Audited {EventType} {MessageId} for order {OrderId} (correlation {CorrelationId}, delivery count {DeliveryCount})",
                context.EventType,
                context.MessageId,
                orderId,
                context.CorrelationId,
                context.DeliveryCount);
        }
    }

    /// <summary>Fixed-width UTC round-trip format, so that text comparison in SQL equals time order.</summary>
    internal static string FormatTimestamp(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);
}
