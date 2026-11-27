using System.Globalization;
using Microsoft.Data.Sqlite;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

namespace OrderEvents.Consumer.Shipping;

/// <summary>
/// Prepares the shipment of an order. Side effects live in the consumer database
/// (%ROOT%\data\OrderEvents.Shipping\shipping.db) and are written in the dedup transaction, so a
/// redelivered message never prepares or cancels a shipment twice.
/// </summary>
internal sealed class ShippingHandler(
    TransientFailureSimulator failureSimulator,
    TimeProvider timeProvider,
    ILogger<ShippingHandler> logger) : IEventHandler
{
    internal const string StatusPreparing = "Preparing";
    internal const string StatusCancelled = "Cancelled";

    public async Task EnsureSchemaAsync(SqliteConnection connection, SqliteTransaction transaction, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        using var command = connection.CreateCommand();
        command.Transaction = transaction;

        // pending_cancellations: an OrderCancelled can be processed before its OrderCreated (see
        // HandleCancelledAsync); it is parked here and applied when the OrderCreated arrives.
        command.CommandText =
            """
            CREATE TABLE IF NOT EXISTS shipments (
                shipment_id TEXT NOT NULL PRIMARY KEY,
                order_id    TEXT NOT NULL UNIQUE,
                customer_id TEXT NOT NULL,
                status      TEXT NOT NULL CHECK (status IN ('Preparing', 'Cancelled')),
                created_at  TEXT NOT NULL,
                updated_at  TEXT NOT NULL,
                message_id  TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pending_cancellations (
                order_id     TEXT NOT NULL PRIMARY KEY,
                reason       TEXT NOT NULL,
                cancelled_at TEXT NOT NULL,
                message_id   TEXT NOT NULL,
                received_at  TEXT NOT NULL
            );
            """;
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task HandleAsync(EventContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.Event switch
        {
            OrderCreated created => HandleCreatedAsync(context, created, cancellationToken),
            OrderCancelled cancelled => HandleCancelledAsync(context, cancelled, cancellationToken),

            // A type known to the classifier but not to this handler: retrying cannot help.
            _ => throw new PermanentMessageException(string.Create(
                CultureInfo.InvariantCulture,
                $"Event type {context.EventType} is not handled by the shipping consumer.")),
        };
    }

    private async Task HandleCreatedAsync(EventContext context, OrderCreated created, CancellationToken cancellationToken)
    {
        if (created.OrderId == Guid.Empty || string.IsNullOrWhiteSpace(created.CustomerId))
        {
            throw new PermanentMessageException("OrderCreated without OrderId or CustomerId cannot be shipped.");
        }

        // After validation: an invalid message must go to the DLQ at once, not after simulated retries.
        failureSimulator.ThrowIfFailureSimulated(context.MessageId);

        var orderId = FormatOrderId(created.OrderId);
        var now = Now();

        string? pendingReason;
        using (var pending = context.CreateCommand("SELECT reason FROM pending_cancellations WHERE order_id = $order;"))
        {
            pending.Parameters.AddWithValue("$order", orderId);
            pendingReason = await pending.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string;
        }

        var status = pendingReason is null ? StatusPreparing : StatusCancelled;
        var shipmentId = Guid.CreateVersion7(timeProvider.GetUtcNow()).ToString("D");
        int inserted;
        using (var insert = context.CreateCommand(
            "INSERT OR IGNORE INTO shipments (shipment_id, order_id, customer_id, status, created_at, updated_at, message_id) " +
            "VALUES ($shipment, $order, $customer, $status, $now, $now, $message);"))
        {
            insert.Parameters.AddWithValue("$shipment", shipmentId);
            insert.Parameters.AddWithValue("$order", orderId);
            insert.Parameters.AddWithValue("$customer", created.CustomerId);
            insert.Parameters.AddWithValue("$status", status);
            insert.Parameters.AddWithValue("$now", now);
            insert.Parameters.AddWithValue("$message", context.MessageId);
            inserted = await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        if (pendingReason is not null)
        {
            using var delete = context.CreateCommand("DELETE FROM pending_cancellations WHERE order_id = $order;");
            delete.Parameters.AddWithValue("$order", orderId);
            await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        if (inserted == 0)
        {
            // Dedup is per MessageId; this covers a second OrderCreated for the same order with a
            // different MessageId (e.g. republished by hand from the DLQ with a new id).
            logger.LogInformation(
                "Shipment for order {OrderId} already exists; OrderCreated {MessageId} ignored",
                created.OrderId, context.MessageId);
        }
        else if (pendingReason is not null)
        {
            logger.LogInformation(
                "Shipment {ShipmentId} for order {OrderId} created as {Status}: a cancellation ({CancelReason}) arrived before the order",
                shipmentId, created.OrderId, status, pendingReason);
        }
        else
        {
            logger.LogInformation(
                "Preparing shipment {ShipmentId} for order {OrderId} of customer {CustomerId}",
                shipmentId, created.OrderId, created.CustomerId);
        }
    }

    private async Task HandleCancelledAsync(EventContext context, OrderCancelled cancelled, CancellationToken cancellationToken)
    {
        if (cancelled.OrderId == Guid.Empty)
        {
            throw new PermanentMessageException("OrderCancelled without OrderId cannot be applied.");
        }

        failureSimulator.ThrowIfFailureSimulated(context.MessageId);

        var orderId = FormatOrderId(cancelled.OrderId);
        var now = Now();

        int updated;
        using (var update = context.CreateCommand(
            "UPDATE shipments SET status = $cancelled, updated_at = $now, message_id = $message " +
            "WHERE order_id = $order AND status <> $cancelled;"))
        {
            update.Parameters.AddWithValue("$cancelled", StatusCancelled);
            update.Parameters.AddWithValue("$now", now);
            update.Parameters.AddWithValue("$message", context.MessageId);
            update.Parameters.AddWithValue("$order", orderId);
            updated = await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        if (updated == 1)
        {
            logger.LogInformation("Shipment for order {OrderId} cancelled: {CancelReason}", cancelled.OrderId, cancelled.Reason);
            return;
        }

        using (var exists = context.CreateCommand("SELECT 1 FROM shipments WHERE order_id = $order;"))
        {
            exists.Parameters.AddWithValue("$order", orderId);
            if (await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null)
            {
                logger.LogInformation("Shipment for order {OrderId} was already cancelled; {MessageId} changes nothing", cancelled.OrderId, context.MessageId);
                return;
            }
        }

        // No shipment yet. Ordering between the two events of an order is not guaranteed here: the
        // OrderCreated may have been dead-lettered and replayed from the DLQ after the cancellation,
        // or be redelivered after a channel failure behind later messages (RabbitMQ keeps order
        // only for messages published on one channel and delivered once). Failing would just send
        // a valid cancellation to the DLQ, so it is parked and honoured when the order arrives.
        using (var park = context.CreateCommand(
            "INSERT OR IGNORE INTO pending_cancellations (order_id, reason, cancelled_at, message_id, received_at) " +
            "VALUES ($order, $reason, $cancelledAt, $message, $now);"))
        {
            park.Parameters.AddWithValue("$order", orderId);
            park.Parameters.AddWithValue("$reason", cancelled.Reason ?? string.Empty);
            park.Parameters.AddWithValue("$cancelledAt", cancelled.CancelledAt.ToString("O", CultureInfo.InvariantCulture));
            park.Parameters.AddWithValue("$message", context.MessageId);
            park.Parameters.AddWithValue("$now", now);
            await park.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        logger.LogWarning(
            "No shipment for order {OrderId} yet: cancellation {MessageId} stored as pending, applied when OrderCreated arrives",
            cancelled.OrderId, context.MessageId);
    }

    private static string FormatOrderId(Guid orderId) => orderId.ToString("D");

    private string Now() => timeProvider.GetUtcNow().ToString("O", CultureInfo.InvariantCulture);
}
