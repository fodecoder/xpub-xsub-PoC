using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.Consumer.Billing.Tests;

/// <summary>
/// Runs <see cref="BillingHandler"/> through the real <see cref="SqliteConsumerStore"/> (same
/// transaction, dedup and rollback as in production) on a temporary database.
/// </summary>
public sealed class BillingHandlerTests : IDisposable
{
    private static readonly DateTimeOffset Now = new(2026, 11, 26, 10, 0, 0, TimeSpan.Zero);

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "oe-billing-" + Guid.NewGuid().ToString("N"));
    private readonly SqliteConsumerStore _store;
    private readonly FakeTimeProvider _time = new(Now);
    private readonly ListLogger<BillingHandler> _logger = new();
    private readonly RecordingTerminator _terminator = new();

    public BillingHandlerTests()
    {
        _store = new SqliteConsumerStore(Path.Combine(_directory, "billing.db"));
    }

    [Fact]
    public async Task OrderCreated_issues_one_invoice_with_invariant_amount()
    {
        var previous = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("it-IT");
        try
        {
            var order = NewOrder(1234.50m, "eur");

            var outcome = await ProcessAsync(order, "m-1");

            Assert.Equal(ProcessingOutcome.Processed, outcome);
            var invoice = Assert.Single(await InvoicesAsync());
            Assert.Equal(BillingHandler.InvoiceIdFor(order.OrderId), invoice.InvoiceId);
            Assert.Equal("INV-" + order.OrderId.ToString("D"), invoice.InvoiceId);
            Assert.Equal(order.OrderId.ToString("D"), invoice.OrderId);
            Assert.Equal("C-42", invoice.CustomerId);
            Assert.Equal("1234.50", invoice.Amount);
            Assert.Equal("EUR", invoice.Currency);
            Assert.Equal("m-1", invoice.MessageId);
            Assert.Equal("2026-11-26T10:00:00.0000000+00:00", invoice.IssuedAt);
            Assert.Null(invoice.CancelledAt);
            Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Information && e.Message.StartsWith("Invoice INV-", StringComparison.Ordinal));
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    [Fact]
    public async Task Same_message_id_twice_is_a_duplicate()
    {
        var order = NewOrder();

        Assert.Equal(ProcessingOutcome.Processed, await ProcessAsync(order, "m-1"));
        Assert.Equal(ProcessingOutcome.Duplicate, await ProcessAsync(order, "m-1"));

        Assert.Single(await InvoicesAsync());
    }

    [Fact]
    public async Task Same_order_with_another_message_id_does_not_issue_a_second_invoice()
    {
        var order = NewOrder();

        await ProcessAsync(order, "m-1");
        var outcome = await ProcessAsync(order with { Amount = 1m }, "m-2");

        Assert.Equal(ProcessingOutcome.Processed, outcome);
        var invoice = Assert.Single(await InvoicesAsync());
        Assert.Equal("m-1", invoice.MessageId);
        Assert.Equal("99.90", invoice.Amount);
        Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Information && e.Message.Contains("already exists", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-10.00")]
    public async Task Non_positive_amount_is_permanent_and_writes_nothing(string amount)
    {
        var order = NewOrder(decimal.Parse(amount, CultureInfo.InvariantCulture));

        await Assert.ThrowsAsync<PermanentMessageException>(() => ProcessAsync(order, "m-1"));

        Assert.Empty(await InvoicesAsync());
        Assert.False(await _store.IsProcessedAsync("m-1", TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData("")]
    [InlineData("EU")]
    [InlineData("EURO")]
    [InlineData("E1R")]
    [InlineData("€UR")]
    public async Task Invalid_currency_is_permanent(string currency)
    {
        await Assert.ThrowsAsync<PermanentMessageException>(() => ProcessAsync(NewOrder(currency: currency), "m-1"));

        Assert.Empty(await InvoicesAsync());
    }

    [Fact]
    public async Task Missing_customer_is_permanent()
    {
        await Assert.ThrowsAsync<PermanentMessageException>(() => ProcessAsync(NewOrder() with { CustomerId = " " }, "m-1"));
    }

    [Fact]
    public async Task Cancel_after_create_marks_invoice_and_issues_one_credit_note()
    {
        var order = NewOrder();
        await ProcessAsync(order, "m-1");
        _time.Advance(TimeSpan.FromMinutes(5));

        await ProcessAsync(Cancel(order.OrderId), "m-2");
        await ProcessAsync(Cancel(order.OrderId), "m-3");

        var invoice = Assert.Single(await InvoicesAsync());
        Assert.Equal("2026-11-26T09:30:00.0000000+00:00", invoice.CancelledAt);
        var note = Assert.Single(await CreditNotesAsync());
        Assert.Equal("CN-" + order.OrderId.ToString("D"), note.CreditNoteId);
        Assert.Equal(invoice.InvoiceId, note.InvoiceId);
        Assert.Equal("99.90", note.Amount);
        Assert.Equal("EUR", note.Currency);
        Assert.Equal("customer request", note.Reason);
        Assert.Equal("m-2", note.MessageId);
        Assert.Equal("2026-11-26T10:05:00.0000000+00:00", note.IssuedAt);
        Assert.Equal(0L, await CountAsync("pending_cancellations"));
    }

    [Fact]
    public async Task Cancel_before_create_is_pending_then_applied_when_the_invoice_is_issued()
    {
        var order = NewOrder();

        await ProcessAsync(Cancel(order.OrderId), "m-cancel");
        await ProcessAsync(Cancel(order.OrderId), "m-cancel-again");

        Assert.Empty(await InvoicesAsync());
        Assert.Equal(1L, await CountAsync("pending_cancellations"));

        await ProcessAsync(order, "m-create");

        var invoice = Assert.Single(await InvoicesAsync());
        Assert.Equal("2026-11-26T09:30:00.0000000+00:00", invoice.CancelledAt);
        var note = Assert.Single(await CreditNotesAsync());
        Assert.Equal("m-cancel", note.MessageId);
        Assert.Equal(0L, await CountAsync("pending_cancellations"));
    }

    [Fact]
    public async Task Crash_switch_terminates_before_commit_on_first_delivery_only()
    {
        var order = NewOrder(42.00m);
        var handler = NewHandler(crashOnAmount: 42m);

        await Assert.ThrowsAsync<SimulatedTerminationException>(() => ProcessAsync(order, "m-1", deliveryCount: 0, handler));

        Assert.Equal(1, _terminator.Calls);
        Assert.Empty(await InvoicesAsync());
        Assert.False(await _store.IsProcessedAsync("m-1", TestContext.Current.CancellationToken));
        Assert.Contains(_logger.Entries, e => e.Level == LogLevel.Critical);

        // Redelivery after the crash: x-delivery-count is now 1, so it is processed normally.
        var outcome = await ProcessAsync(order, "m-1", deliveryCount: 1, handler);

        Assert.Equal(ProcessingOutcome.Processed, outcome);
        Assert.Equal(1, _terminator.Calls);
        Assert.Single(await InvoicesAsync());
    }

    [Fact]
    public async Task Crash_switch_ignores_other_amounts_and_is_off_by_default()
    {
        await ProcessAsync(NewOrder(41.99m), "m-1", deliveryCount: 0, NewHandler(crashOnAmount: 42m));
        await ProcessAsync(NewOrder(42m), "m-2", deliveryCount: 0, NewHandler(crashOnAmount: null));

        Assert.Equal(0, _terminator.Calls);
        Assert.Equal(2, (await InvoicesAsync()).Count);
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private BillingHandler NewHandler(decimal? crashOnAmount = null) =>
        new(Options.Create(new BillingOptions { SimulateCrashOnOrderAmount = crashOnAmount }), _terminator, _time, _logger);

    private async Task<ProcessingOutcome> ProcessAsync(IOrderEvent orderEvent, string messageId, long deliveryCount = 0, BillingHandler? handler = null)
    {
        var ct = TestContext.Current.CancellationToken;
        handler ??= NewHandler();
        await _store.InitializeAsync(handler, ct);
        var incoming = new IncomingEvent(messageId, "corr-1", EventTypes.For(orderEvent.GetType()), orderEvent, deliveryCount, Now);
        return await _store.ProcessAsync(ConsumerNames.Billing, incoming, handler.HandleAsync, _time, ct);
    }

    private static OrderCreated NewOrder(decimal amount = 99.90m, string currency = "EUR") =>
        new(Guid.CreateVersion7(), "C-42", amount, currency, Now.AddHours(-1));

    private static OrderCancelled Cancel(Guid orderId) => new(orderId, "customer request", Now.AddMinutes(-30));

    private async Task<SqliteConnection> OpenAsync()
    {
        var connection = new SqliteConnection("Data Source=" + _store.DatabasePath + ";Mode=ReadOnly;Pooling=False");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return connection;
    }

    private async Task<long> CountAsync(string table)
    {
        await using var connection = await OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM " + table + ";";
        return (long)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    private async Task<List<InvoiceRow>> InvoicesAsync()
    {
        await using var connection = await OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT invoice_id, order_id, customer_id, amount, currency, issued_at, message_id, cancelled_at FROM invoices;";
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var rows = new List<InvoiceRow>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            rows.Add(new InvoiceRow(
                reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3),
                reader.GetString(4), reader.GetString(5), reader.GetString(6), reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return rows;
    }

    private async Task<List<CreditNoteRow>> CreditNotesAsync()
    {
        await using var connection = await OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT credit_note_id, invoice_id, amount, currency, reason, issued_at, message_id FROM credit_notes;";
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var rows = new List<CreditNoteRow>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            rows.Add(new CreditNoteRow(
                reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3),
                reader.GetString(4), reader.GetString(5), reader.GetString(6)));
        }

        return rows;
    }

    private sealed record InvoiceRow(
        string InvoiceId, string OrderId, string CustomerId, string Amount, string Currency, string IssuedAt, string MessageId, string? CancelledAt);

    private sealed record CreditNoteRow(
        string CreditNoteId, string InvoiceId, string Amount, string Currency, string Reason, string IssuedAt, string MessageId);

    private sealed class SimulatedTerminationException : Exception
    {
        public SimulatedTerminationException()
            : base("Simulated process termination.")
        {
        }
    }

    private sealed class RecordingTerminator : IProcessTerminator
    {
        public int Calls { get; private set; }

        [DoesNotReturn]
        public void Terminate(string message)
        {
            Calls++;

            // Throwing unwinds like a crash would, as far as the store is concerned: no commit.
            throw new SimulatedTerminationException();
        }
    }
}

internal sealed class ListLogger<T> : ILogger<T>
{
    public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        ArgumentNullException.ThrowIfNull(formatter);
        Entries.Enqueue((logLevel, formatter(state, exception)));
    }
}
