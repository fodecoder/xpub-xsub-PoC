using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.Consumer.Shipping.Tests;

/// <summary>Runs the handler through the real <see cref="SqliteConsumerStore"/> on a temp database,
/// so every assertion includes the dedup transaction the service uses.</summary>
public sealed class ShippingHandlerTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), "oe-shipping-" + Guid.NewGuid().ToString("N"));
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 26, 10, 0, 0, TimeSpan.Zero));
    private readonly MutableOptionsMonitor<ShippingOptions> _options = new(new ShippingOptions());
    private readonly SqliteConsumerStore _store;
    private readonly ShippingHandler _handler;
    private readonly TransientFailureSimulator _simulator;

    public ShippingHandlerTests()
    {
        _store = new SqliteConsumerStore(Path.Combine(_directory, ConsumerNames.Shipping + ".db"));
        _simulator = new TransientFailureSimulator(_options, NullLogger<TransientFailureSimulator>.Instance);
        _handler = new ShippingHandler(_simulator, _time, NullLogger<ShippingHandler>.Instance);
    }

    [Fact]
    public async Task OrderCreated_prepares_one_shipment()
    {
        var ct = await InitializeAsync();
        var order = NewOrder();

        var outcome = await ProcessAsync(Created(order), ct);

        Assert.Equal(ProcessingOutcome.Processed, outcome);
        var shipment = Assert.Single(await ShipmentsAsync(ct));
        Assert.Equal(order.OrderId.ToString("D"), shipment.OrderId);
        Assert.Equal("C-42", shipment.CustomerId);
        Assert.Equal(ShippingHandler.StatusPreparing, shipment.Status);
        Assert.True(Guid.TryParse(shipment.ShipmentId, out _));
    }

    [Fact]
    public async Task Same_message_twice_is_a_duplicate()
    {
        var ct = await InitializeAsync();
        var message = Created(NewOrder());

        Assert.Equal(ProcessingOutcome.Processed, await ProcessAsync(message, ct));
        Assert.Equal(ProcessingOutcome.Duplicate, await ProcessAsync(message, ct));

        Assert.Single(await ShipmentsAsync(ct));
    }

    [Fact]
    public async Task Second_OrderCreated_for_the_same_order_with_another_message_id_is_ignored()
    {
        var ct = await InitializeAsync();
        var order = NewOrder();
        var first = Created(order);

        await ProcessAsync(first, ct);
        Assert.Equal(ProcessingOutcome.Processed, await ProcessAsync(Created(order), ct));

        var shipment = Assert.Single(await ShipmentsAsync(ct));
        Assert.Equal(first.MessageId, shipment.MessageId);
    }

    [Fact]
    public async Task OrderCancelled_after_OrderCreated_cancels_the_shipment()
    {
        var ct = await InitializeAsync();
        var order = NewOrder();
        await ProcessAsync(Created(order), ct);
        _time.Advance(TimeSpan.FromMinutes(5));
        var cancel = Cancelled(order.OrderId);

        await ProcessAsync(cancel, ct);

        var shipment = Assert.Single(await ShipmentsAsync(ct));
        Assert.Equal(ShippingHandler.StatusCancelled, shipment.Status);
        Assert.Equal(cancel.MessageId, shipment.MessageId);
        Assert.NotEqual(shipment.CreatedAt, shipment.UpdatedAt);
        Assert.Equal(0L, await ScalarAsync<long>("SELECT COUNT(*) FROM pending_cancellations;", ct));
    }

    [Fact]
    public async Task Repeated_cancellation_with_another_message_id_changes_nothing()
    {
        var ct = await InitializeAsync();
        var order = NewOrder();
        await ProcessAsync(Created(order), ct);
        var firstCancel = Cancelled(order.OrderId);
        await ProcessAsync(firstCancel, ct);

        await ProcessAsync(Cancelled(order.OrderId), ct);

        var shipment = Assert.Single(await ShipmentsAsync(ct));
        Assert.Equal(ShippingHandler.StatusCancelled, shipment.Status);
        Assert.Equal(firstCancel.MessageId, shipment.MessageId);
    }

    [Fact]
    public async Task OrderCancelled_before_OrderCreated_is_parked_and_honoured_later()
    {
        var ct = await InitializeAsync();
        var order = NewOrder();

        await ProcessAsync(Cancelled(order.OrderId), ct);

        Assert.Empty(await ShipmentsAsync(ct));
        Assert.Equal(1L, await ScalarAsync<long>("SELECT COUNT(*) FROM pending_cancellations;", ct));

        await ProcessAsync(Created(order), ct);

        var shipment = Assert.Single(await ShipmentsAsync(ct));
        Assert.Equal(ShippingHandler.StatusCancelled, shipment.Status);
        Assert.Equal(0L, await ScalarAsync<long>("SELECT COUNT(*) FROM pending_cancellations;", ct));
    }

    [Fact]
    public async Task Simulated_transient_failures_roll_back_and_then_succeed()
    {
        var ct = await InitializeAsync();
        _options.CurrentValue = new ShippingOptions { SimulateTransientFailures = 2 };
        var message = Created(NewOrder());

        for (var attempt = 1; attempt <= 2; attempt++)
        {
            await Assert.ThrowsAsync<SimulatedTransientFailureException>(() => ProcessAsync(message, ct));
            Assert.Empty(await ShipmentsAsync(ct));
            Assert.False(await _store.IsProcessedAsync(message.MessageId, ct));
        }

        Assert.Equal(ProcessingOutcome.Processed, await ProcessAsync(message, ct));
        Assert.Single(await ShipmentsAsync(ct));
        Assert.Equal(0, _simulator.PendingCount);
    }

    [Fact]
    public async Task Simulation_disabled_by_default()
    {
        var ct = await InitializeAsync();

        Assert.Equal(ProcessingOutcome.Processed, await ProcessAsync(Created(NewOrder()), ct));
        Assert.Equal(0, _simulator.PendingCount);
    }

    [Fact]
    public async Task OrderCreated_without_customer_is_permanent_and_not_retried_by_the_simulator()
    {
        var ct = await InitializeAsync();
        _options.CurrentValue = new ShippingOptions { SimulateTransientFailures = 5 };
        var message = Created(NewOrder() with { CustomerId = " " });

        await Assert.ThrowsAsync<PermanentMessageException>(() => ProcessAsync(message, ct));

        Assert.Empty(await ShipmentsAsync(ct));
        Assert.Equal(0, _simulator.PendingCount);
    }

    public void Dispose()
    {
        // Pooled connections keep the files open and would block the directory delete.
        SqliteConnection.ClearAllPools();
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private async Task<CancellationToken> InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        await _store.InitializeAsync(_handler, ct);
        return ct;
    }

    private Task<ProcessingOutcome> ProcessAsync(IncomingEvent incoming, CancellationToken ct) =>
        _store.ProcessAsync(ConsumerNames.Shipping, incoming, _handler.HandleAsync, _time, ct);

    private static OrderCreated NewOrder() => new(Guid.CreateVersion7(), "C-42", 99.90m, "EUR", DateTimeOffset.UtcNow);

    private static IncomingEvent Created(OrderCreated order) =>
        new(Guid.NewGuid().ToString("D"), "corr-1", EventTypes.OrderCreated, order, 0, null);

    private static IncomingEvent Cancelled(Guid orderId) =>
        new(Guid.NewGuid().ToString("D"), "corr-1", EventTypes.OrderCancelled, new OrderCancelled(orderId, "customer request", DateTimeOffset.UtcNow), 0, null);

    private SqliteConnection OpenReadOnly() =>
        new(new SqliteConnectionStringBuilder { DataSource = _store.DatabasePath, Mode = SqliteOpenMode.ReadOnly, Pooling = false }.ToString());

    private async Task<T> ScalarAsync<T>(string sql, CancellationToken ct)
    {
        await using var connection = OpenReadOnly();
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private async Task<List<ShipmentRow>> ShipmentsAsync(CancellationToken ct)
    {
        await using var connection = OpenReadOnly();
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT shipment_id, order_id, customer_id, status, created_at, updated_at, message_id FROM shipments;";
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<ShipmentRow>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new ShipmentRow(
                reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3),
                reader.GetString(4), reader.GetString(5), reader.GetString(6)));
        }

        return rows;
    }

    private sealed record ShipmentRow(
        string ShipmentId, string OrderId, string CustomerId, string Status, string CreatedAt, string UpdatedAt, string MessageId);

    private sealed class MutableOptionsMonitor<T>(T value) : IOptionsMonitor<T>
    {
        public T CurrentValue { get; set; } = value;

        public T Get(string? name) => CurrentValue;

        public IDisposable? OnChange(Action<T, string?> listener) => null;
    }
}
