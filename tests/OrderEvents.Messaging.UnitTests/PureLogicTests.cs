using System.Net;
using System.Net.Sockets;
using System.Text;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.Messaging.UnitTests;

public class RetryPolicyTests
{
    [Theory]
    [InlineData(1, 1000)]
    [InlineData(2, 2000)]
    [InlineData(3, 4000)]
    [InlineData(5, 16000)]
    [InlineData(6, 30000)]
    [InlineData(1000, 30000)]
    public void Backoff_doubles_and_caps(int attempt, int expectedMs)
    {
        var delay = RetryPolicy.Backoff(attempt, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30));
        Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), delay);
    }

    [Fact]
    public void Backoff_rejects_invalid_arguments()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => RetryPolicy.Backoff(0, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2)));
        Assert.Throws<ArgumentOutOfRangeException>(() => RetryPolicy.Backoff(1, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(2)));
    }

    [Theory]
    [InlineData(1, 3, true)]
    [InlineData(2, 3, true)]
    [InlineData(3, 3, false)]
    [InlineData(1, 1, false)]
    public void ShouldRetry_stops_at_max_attempts(int failedAttempt, int maxAttempts, bool expected) =>
        Assert.Equal(expected, RetryPolicy.ShouldRetry(failedAttempt, maxAttempts));
}

public class PortValidatorTests
{
    [Theory]
    [InlineData(0, false)]
    [InlineData(-1, false)]
    [InlineData(1, true)]
    [InlineData(5672, true)]
    [InlineData(65535, true)]
    [InlineData(65536, false)]
    public void IsInRange(int port, bool expected) => Assert.Equal(expected, PortValidator.IsInRange(port));

    [Theory]
    [InlineData("5672", true, 5672)]
    [InlineData("65535", true, 65535)]
    [InlineData("0", false, 0)]
    [InlineData("65536", false, 0)]
    [InlineData("+80", false, 0)]
    [InlineData(" 80", false, 0)]
    [InlineData("80a", false, 0)]
    [InlineData("", false, 0)]
    [InlineData(null, false, 0)]
    public void TryParse(string? text, bool expected, int expectedPort)
    {
        Assert.Equal(expected, PortValidator.TryParse(text, out var port));
        if (expected)
        {
            Assert.Equal(expectedPort, port);
        }
    }

    [Fact]
    public void Check_reports_out_of_range() => Assert.Equal(PortCheckResult.OutOfRange, PortValidator.Check(70000));

    [Fact]
    public void Check_reports_port_bound_on_loopback_as_in_use()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            Assert.Equal(PortCheckResult.InUse, PortValidator.Check(port));
        }
        finally
        {
            listener.Stop();
        }
    }

    [Fact]
    public void Check_reports_released_port_as_available()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();

        Assert.Equal(PortCheckResult.Available, PortValidator.Check(port));
    }
}

public class EventSerializationTests
{
    [Fact]
    public void Event_types_map_both_ways()
    {
        Assert.Equal(EventTypes.OrderCreated, EventTypes.For<OrderCreated>());
        Assert.Equal(EventTypes.OrderCancelled, EventTypes.For<OrderCancelled>());
        Assert.True(EventTypes.TryGetClrType(EventTypes.OrderCreated, out var created));
        Assert.Equal(typeof(OrderCreated), created);
        Assert.False(EventTypes.TryGetClrType("orderevents.unknown.v1", out _));
        Assert.False(EventTypes.TryGetClrType(null, out _));
    }

    [Fact]
    public void OrderCreated_round_trips_through_json()
    {
        var original = new OrderCreated(Guid.CreateVersion7(), "C-1", 12.34m, "EUR", new DateTimeOffset(2026, 11, 26, 10, 0, 0, TimeSpan.Zero));
        var body = EventJson.Serialize(original);

        Assert.Contains("\"orderId\"", Encoding.UTF8.GetString(body), StringComparison.Ordinal);
        Assert.Equal(original, EventJson.Deserialize(body, typeof(OrderCreated)));
    }

    [Fact]
    public void OrderCancelled_round_trips_through_json()
    {
        var original = new OrderCancelled(Guid.CreateVersion7(), "customer request", DateTimeOffset.UnixEpoch);
        Assert.Equal(original, EventJson.Deserialize(EventJson.Serialize(original), typeof(OrderCancelled)));
    }
}

public class MessageIdsTests
{
    [Fact]
    public void Name_based_v8_matches_the_rfc_9562_appendix_b2_example()
    {
        var dns = new Guid("6ba7b810-9dad-11d1-80b4-00c04fd430c8");
        Assert.Equal(new Guid("5c146b14-3c52-8afd-938a-375d0df1fbf6"), MessageIds.NameBasedV8(dns, "www.example.com"));
    }

    [Fact]
    public void Same_event_always_gets_the_same_message_id()
    {
        var orderId = Guid.CreateVersion7();
        var first = new OrderCreated(orderId, "C-1", 1m, "EUR", DateTimeOffset.UnixEpoch);
        var retried = first with { CreatedAt = DateTimeOffset.UtcNow };

        Assert.Equal(MessageIds.For(first), MessageIds.For(retried));
    }

    [Fact]
    public void Event_type_and_order_both_change_the_message_id()
    {
        var orderId = Guid.CreateVersion7();
        var created = MessageIds.For(new OrderCreated(orderId, "C-1", 1m, "EUR", DateTimeOffset.UnixEpoch));
        var cancelled = MessageIds.For(new OrderCancelled(orderId, "r", DateTimeOffset.UnixEpoch));
        var otherOrder = MessageIds.For(new OrderCreated(Guid.CreateVersion7(), "C-1", 1m, "EUR", DateTimeOffset.UnixEpoch));

        Assert.NotEqual(created, cancelled);
        Assert.NotEqual(created, otherOrder);
    }

    [Fact]
    public void Message_id_is_a_version_8_variant_10_uuid()
    {
        var id = Guid.Parse(MessageIds.For(new OrderCancelled(Guid.CreateVersion7(), "r", DateTimeOffset.UnixEpoch)));

        Assert.Equal(8, id.Version);
        Assert.Equal(0b10, id.ToByteArray(bigEndian: true)[8] >> 6);
    }
}

public class DeliveryClassifierTests
{
    private static readonly byte[] ValidBody = EventJson.Serialize(new OrderCreated(Guid.CreateVersion7(), "C-1", 1m, "EUR", DateTimeOffset.UnixEpoch));

    [Fact]
    public void Valid_delivery_is_an_event()
    {
        var result = DeliveryClassifier.Classify("m-1", "c-1", EventTypes.OrderCreated, ValidBody, null, 1_700_000_000);

        Assert.False(result.IsPoison);
        Assert.Equal("m-1", result.Event!.MessageId);
        Assert.Equal("c-1", result.Event.CorrelationId);
        Assert.IsType<OrderCreated>(result.Event.Event);
        Assert.Equal(0, result.Event.DeliveryCount);
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(1_700_000_000), result.Event.Timestamp);
    }

    [Theory]
    [InlineData(null, EventTypes.OrderCreated, "{}")]
    [InlineData("  ", EventTypes.OrderCreated, "{}")]
    [InlineData("m-1", "orderevents.unknown.v1", "{}")]
    [InlineData("m-1", null, "{}")]
    [InlineData("m-1", EventTypes.OrderCreated, "{not json")]
    [InlineData("m-1", EventTypes.OrderCreated, "null")]
    [InlineData("m-1", EventTypes.OrderCreated, "")]
    public void Unprocessable_delivery_is_poison(string? messageId, string? type, string body)
    {
        var result = DeliveryClassifier.Classify(messageId, null, type, Encoding.UTF8.GetBytes(body), null, null);

        Assert.True(result.IsPoison);
        Assert.False(string.IsNullOrEmpty(result.PoisonReason));
    }

    [Fact]
    public void Delivery_count_is_read_from_any_integer_header_type()
    {
        Assert.Equal(0, DeliveryClassifier.DeliveryCount(null));
        Assert.Equal(0, DeliveryClassifier.DeliveryCount(new Dictionary<string, object?>()));
        Assert.Equal(3, DeliveryClassifier.DeliveryCount(new Dictionary<string, object?> { [MessageHeaders.DeliveryCount] = 3L }));
        Assert.Equal(4, DeliveryClassifier.DeliveryCount(new Dictionary<string, object?> { [MessageHeaders.DeliveryCount] = 4 }));
        Assert.Equal(5, DeliveryClassifier.DeliveryCount(new Dictionary<string, object?> { [MessageHeaders.DeliveryCount] = "5"u8.ToArray() }));
    }
}

public class TopologyArgumentsTests
{
    [Fact]
    public void Queue_arguments_match_adr_0002()
    {
        var args = TopologyArguments.ForQueue(ConsumerNames.Billing);

        Assert.Equal("quorum", args["x-queue-type"]);
        Assert.Equal(Topology.DeadLetterExchange, args["x-dead-letter-exchange"]);
        Assert.Equal("billing", args["x-dead-letter-routing-key"]);
        Assert.Equal(20, args["x-delivery-limit"]);
        Assert.Equal("at-least-once", args["x-dead-letter-strategy"]);
        Assert.Equal("reject-publish", args["x-overflow"]);
        Assert.False(args.ContainsKey("x-expires"));
        Assert.False(args.ContainsKey("x-max-length"));
    }

    [Fact]
    public void Dead_letter_queue_arguments_disable_the_delivery_limit()
    {
        var args = TopologyArguments.ForDeadLetterQueue(ConsumerNames.Audit);

        Assert.Equal(2, args.Count);
        Assert.Equal("quorum", args["x-queue-type"]);
        Assert.Equal(-1, args["x-delivery-limit"]);
    }

    [Fact]
    public void Invalid_consumer_name_is_rejected()
    {
        Assert.Throws<ArgumentException>(() => TopologyArguments.ForQueue("Billing"));
        Assert.Throws<ArgumentException>(() => TopologyArguments.ForDeadLetterQueue("a b"));
    }

    [Fact]
    public void Every_call_returns_a_new_dictionary()
    {
        var first = TopologyArguments.ForQueue(ConsumerNames.Shipping);
        first["x-delivery-limit"] = 1;
        Assert.Equal(20, TopologyArguments.ForQueue(ConsumerNames.Shipping)["x-delivery-limit"]);
    }
}
