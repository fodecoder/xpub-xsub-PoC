using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

namespace OrderEvents.Consumer.Billing;

/// <summary>
/// Billing: issues an invoice for every created order and a credit note for every cancelled one.
/// All writes go through the store's transaction (EventContext.CreateCommand), so the invoice and
/// the dedup row commit together and the message is acked only afterwards (docs/adr/0012).
/// </summary>
/// <remarks>
/// Two kinds of idempotency are handled:
/// <list type="bullet">
/// <item>same MessageId (broker redelivery, publisher retry): filtered by the store before this handler runs;</item>
/// <item>same order with a different MessageId (e.g. an order republished by hand): the UNIQUE
/// order_id and deterministic invoice/credit-note ids make the second event a logged no-op.</item>
/// </list>
/// </remarks>
internal sealed class BillingHandler(
    IOptions<BillingOptions> options,
    IProcessTerminator terminator,
    TimeProvider timeProvider,
    ILogger<BillingHandler> logger) : IEventHandler
{
    public async Task EnsureSchemaAsync(SqliteConnection connection, SqliteTransaction transaction, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;

        // amount is TEXT holding the invariant decimal string: SQLite has no decimal type and REAL
        // would round money.
        command.CommandText =
            """
            CREATE TABLE IF NOT EXISTS invoices (
                invoice_id   TEXT NOT NULL PRIMARY KEY,
                order_id     TEXT NOT NULL UNIQUE,
                customer_id  TEXT NOT NULL,
                amount       TEXT NOT NULL,
                currency     TEXT NOT NULL,
                issued_at    TEXT NOT NULL,
                message_id   TEXT NOT NULL,
                cancelled_at TEXT NULL
            );
            CREATE TABLE IF NOT EXISTS credit_notes (
                credit_note_id TEXT NOT NULL PRIMARY KEY,
                invoice_id     TEXT NOT NULL UNIQUE REFERENCES invoices (invoice_id),
                order_id       TEXT NOT NULL,
                amount         TEXT NOT NULL,
                currency       TEXT NOT NULL,
                reason         TEXT NOT NULL,
                issued_at      TEXT NOT NULL,
                message_id     TEXT NOT NULL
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
            OrderCreated created => IssueInvoiceAsync(context, created, cancellationToken),
            OrderCancelled cancelled => CancelInvoiceAsync(context, cancelled, cancellationToken),

            // The classifier only lets registered event types through; a new type added to the
            // contracts without billing support cannot be fixed by retrying.
            _ => throw new PermanentMessageException(
                "Billing does not handle event type " + context.EventType + "."),
        };
    }

    public const string InvoicePrefix = "INV-";

    public const string CreditNotePrefix = "CN-";

    public static string InvoiceIdFor(Guid orderId) => InvoicePrefix + OrderKey(orderId);

    public static string CreditNoteIdFor(Guid orderId) => CreditNotePrefix + OrderKey(orderId);

    private async Task IssueInvoiceAsync(EventContext context, OrderCreated created, CancellationToken cancellationToken)
    {
        var currency = ValidateOrder(created);
        var orderId = OrderKey(created.OrderId);
        var invoiceId = InvoiceIdFor(created.OrderId);
        var amount = created.Amount.ToString(CultureInfo.InvariantCulture);
        var now = Timestamp(timeProvider.GetUtcNow());

        int inserted;
        await using (var insert = context.CreateCommand(
            "INSERT INTO invoices (invoice_id, order_id, customer_id, amount, currency, issued_at, message_id) " +
            "VALUES ($invoice, $order, $customer, $amount, $currency, $issued, $message) " +
            "ON CONFLICT DO NOTHING;"))
        {
            insert.Parameters.AddWithValue("$invoice", invoiceId);
            insert.Parameters.AddWithValue("$order", orderId);
            insert.Parameters.AddWithValue("$customer", created.CustomerId);
            insert.Parameters.AddWithValue("$amount", amount);
            insert.Parameters.AddWithValue("$currency", currency);
            insert.Parameters.AddWithValue("$issued", now);
            insert.Parameters.AddWithValue("$message", context.MessageId);
            inserted = await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        if (inserted == 0)
        {
            logger.LogInformation(
                "Invoice {InvoiceId} for order {OrderId} already exists; event {MessageId} does not issue a second one",
                invoiceId, created.OrderId, context.MessageId);
            return;
        }

        SimulateCrashIfRequested(context, created);

        // Ordering between OrderCreated and OrderCancelled is not guaranteed by design (publisher
        // retries, manual republish from the DLQ, redelivery after a failure): a cancellation that
        // arrived first was parked in pending_cancellations and is applied now.
        var pending = await TakePendingCancellationAsync(context, orderId, cancellationToken).ConfigureAwait(false);
        if (pending is not { } cancellation)
        {
            logger.LogInformation(
                "Invoice {InvoiceId} issued for order {OrderId}: {Amount} {Currency} to customer {CustomerId}",
                invoiceId, created.OrderId, amount, currency, created.CustomerId);
            return;
        }

        await ApplyCancellationAsync(context, invoiceId, orderId, amount, currency, cancellation, cancellationToken).ConfigureAwait(false);
        logger.LogInformation(
            "Invoice {InvoiceId} issued for order {OrderId} already cancelled: credit note {CreditNoteId} applied from pending cancellation {CancellationMessageId}",
            invoiceId, created.OrderId, CreditNoteIdFor(created.OrderId), cancellation.MessageId);
    }

    private async Task CancelInvoiceAsync(EventContext context, OrderCancelled cancelled, CancellationToken cancellationToken)
    {
        var orderId = OrderKey(cancelled.OrderId);
        var invoiceId = InvoiceIdFor(cancelled.OrderId);
        var cancellation = new Cancellation(cancelled.Reason ?? string.Empty, Timestamp(cancelled.CancelledAt), context.MessageId);

        string? amount = null;
        string? currency = null;
        var alreadyCancelled = false;
        await using (var select = context.CreateCommand(
            "SELECT amount, currency, cancelled_at FROM invoices WHERE order_id = $order;"))
        {
            select.Parameters.AddWithValue("$order", orderId);
            var reader = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    amount = reader.GetString(0);
                    currency = reader.GetString(1);
                    alreadyCancelled = !reader.IsDBNull(2);
                }
            }
        }

        if (amount is null || currency is null)
        {
            // Ordering is not guaranteed by design: the OrderCreated of this order may still be in
            // the queue, in a retry backoff, or in the DLQ waiting for a manual republish. Park the
            // cancellation; IssueInvoiceAsync applies it when the invoice is finally issued.
            await using var park = context.CreateCommand(
                "INSERT INTO pending_cancellations (order_id, reason, cancelled_at, message_id, received_at) " +
                "VALUES ($order, $reason, $cancelled, $message, $received) " +
                "ON CONFLICT DO NOTHING;");
            park.Parameters.AddWithValue("$order", orderId);
            park.Parameters.AddWithValue("$reason", cancellation.Reason);
            park.Parameters.AddWithValue("$cancelled", cancellation.CancelledAt);
            park.Parameters.AddWithValue("$message", cancellation.MessageId);
            park.Parameters.AddWithValue("$received", Timestamp(timeProvider.GetUtcNow()));
            var parked = await park.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            if (parked == 0)
            {
                logger.LogInformation(
                    "Cancellation of order {OrderId} is already pending; event {MessageId} ignored", cancelled.OrderId, context.MessageId);
            }
            else
            {
                logger.LogInformation(
                    "Cancellation of order {OrderId} received before its invoice: recorded as pending", cancelled.OrderId);
            }

            return;
        }

        if (alreadyCancelled)
        {
            logger.LogInformation(
                "Invoice {InvoiceId} of order {OrderId} is already cancelled; event {MessageId} does not issue a second credit note",
                invoiceId, cancelled.OrderId, context.MessageId);
            return;
        }

        await ApplyCancellationAsync(context, invoiceId, orderId, amount, currency, cancellation, cancellationToken).ConfigureAwait(false);
        logger.LogInformation(
            "Credit note {CreditNoteId} issued for invoice {InvoiceId} of order {OrderId}: {Amount} {Currency}",
            CreditNoteIdFor(cancelled.OrderId), invoiceId, cancelled.OrderId, amount, currency);
    }

    private async Task ApplyCancellationAsync(
        EventContext context, string invoiceId, string orderId, string amount, string currency, Cancellation cancellation, CancellationToken cancellationToken)
    {
        await using (var update = context.CreateCommand(
            "UPDATE invoices SET cancelled_at = $cancelled WHERE invoice_id = $invoice AND cancelled_at IS NULL;"))
        {
            update.Parameters.AddWithValue("$cancelled", cancellation.CancelledAt);
            update.Parameters.AddWithValue("$invoice", invoiceId);
            await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var insert = context.CreateCommand(
            "INSERT INTO credit_notes (credit_note_id, invoice_id, order_id, amount, currency, reason, issued_at, message_id) " +
            "VALUES ($note, $invoice, $order, $amount, $currency, $reason, $issued, $message) " +
            "ON CONFLICT DO NOTHING;");
        insert.Parameters.AddWithValue("$note", CreditNotePrefix + orderId);
        insert.Parameters.AddWithValue("$invoice", invoiceId);
        insert.Parameters.AddWithValue("$order", orderId);
        insert.Parameters.AddWithValue("$amount", amount);
        insert.Parameters.AddWithValue("$currency", currency);
        insert.Parameters.AddWithValue("$reason", cancellation.Reason);
        insert.Parameters.AddWithValue("$issued", Timestamp(timeProvider.GetUtcNow()));
        insert.Parameters.AddWithValue("$message", cancellation.MessageId);
        await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<Cancellation?> TakePendingCancellationAsync(EventContext context, string orderId, CancellationToken cancellationToken)
    {
        Cancellation? pending = null;
        await using (var select = context.CreateCommand(
            "SELECT reason, cancelled_at, message_id FROM pending_cancellations WHERE order_id = $order;"))
        {
            select.Parameters.AddWithValue("$order", orderId);
            var reader = await select.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    pending = new Cancellation(reader.GetString(0), reader.GetString(1), reader.GetString(2));
                }
            }
        }

        if (pending is not null)
        {
            await using var delete = context.CreateCommand("DELETE FROM pending_cancellations WHERE order_id = $order;");
            delete.Parameters.AddWithValue("$order", orderId);
            await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return pending;
    }

    private void SimulateCrashIfRequested(EventContext context, OrderCreated created)
    {
        if (options.Value.SimulateCrashOnOrderAmount is not { } crashAmount
            || created.Amount != crashAmount
            || context.DeliveryCount != 0)
        {
            return;
        }

        logger.LogCritical(
            "DEMO crash switch {Setting} matched amount {Amount} of order {OrderId}: terminating the process before commit; message {MessageId} will be redelivered",
            BillingOptions.SectionName + ":" + nameof(BillingOptions.SimulateCrashOnOrderAmount),
            created.Amount,
            created.OrderId,
            context.MessageId);
        terminator.Terminate("OrderEvents.Billing demo crash switch (Billing:SimulateCrashOnOrderAmount) triggered before commit.");
    }

    /// <summary>Returns the normalized (upper-case) currency.</summary>
    private static string ValidateOrder(OrderCreated created)
    {
        if (created.Amount <= 0m)
        {
            throw new PermanentMessageException(
                "Order " + OrderKey(created.OrderId) + " has a non-positive amount " + created.Amount.ToString(CultureInfo.InvariantCulture) + ".");
        }

        // ISO 4217 alphabetic code shape. The list of active codes is not checked: it changes over
        // time and is not available with InvariantGlobalization.
        if (created.Currency is not { Length: 3 } currency || !currency.All(char.IsAsciiLetter))
        {
            throw new PermanentMessageException(
                "Order " + OrderKey(created.OrderId) + " has an invalid currency '" + created.Currency + "': expected a 3-letter ISO 4217 code.");
        }

        if (string.IsNullOrWhiteSpace(created.CustomerId))
        {
            throw new PermanentMessageException("Order " + OrderKey(created.OrderId) + " has no customer id.");
        }

        return currency.ToUpperInvariant();
    }

    private static string OrderKey(Guid orderId) => orderId.ToString("D", CultureInfo.InvariantCulture);

    private static string Timestamp(DateTimeOffset value) => value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

    private sealed record Cancellation(string Reason, string CancelledAt, string MessageId);
}
