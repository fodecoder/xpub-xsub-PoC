using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using RabbitMQ.Client;
using Xunit;

namespace OrderEvents.IntegrationTests.Infrastructure;

/// <summary>Per-test control of <see cref="RecordingHandler"/>: counts calls, injects failures.</summary>
public sealed class HandlerBehavior
{
    private readonly ConcurrentDictionary<string, int> _calls = new(StringComparer.Ordinal);

    /// <summary>Called before the side effect is written; may throw or block. Arguments: context, attempt (1-based per MessageId in this process).</summary>
    public Func<EventContext, int, CancellationToken, Task>? BeforeWrite { get; set; }

    public ConcurrentBag<long> ObservedDeliveryCounts { get; } = [];

    public int CallsFor(string messageId) => _calls.TryGetValue(messageId, out var n) ? n : 0;

    public int TotalCalls => _calls.Values.Sum();

    internal int Record(string messageId) => _calls.AddOrUpdate(messageId, 1, (_, n) => n + 1);
}

/// <summary>Writes one row per handled event into side_effects, in the store's transaction.</summary>
public sealed class RecordingHandler(HandlerBehavior behavior) : IEventHandler
{
    public async Task EnsureSchemaAsync(SqliteConnection connection, SqliteTransaction transaction, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;

        // No unique key on purpose: a duplicate side effect must be visible as a second row.
        command.CommandText = "CREATE TABLE IF NOT EXISTS side_effects (message_id TEXT NOT NULL, order_id TEXT NOT NULL);";
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task HandleAsync(EventContext context, CancellationToken cancellationToken)
    {
        var attempt = behavior.Record(context.MessageId);
        behavior.ObservedDeliveryCounts.Add(context.DeliveryCount);
        if (behavior.BeforeWrite is { } hook)
        {
            await hook(context, attempt, cancellationToken);
        }

        await using var command = context.CreateCommand("INSERT INTO side_effects (message_id, order_id) VALUES ($m, $o);");
        command.Parameters.AddWithValue("$m", context.MessageId);
        command.Parameters.AddWithValue("$o", context.Event.OrderId.ToString());
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}

public static class TestHosts
{
    public static string[] BrokerArgs(RabbitMqFixture fixture, string vhost, string? user = null, string? password = null) =>
    [
        "--RabbitMq:Host=" + fixture.Host,
        "--RabbitMq:AmqpPort=" + fixture.AmqpPort.ToString(CultureInfo.InvariantCulture),
        "--RabbitMq:VirtualHost=" + vhost,
        "--RabbitMq:UserName=" + (user ?? RabbitMqFixture.AdminUser),
        "--RabbitMq:Password=" + (password ?? RabbitMqFixture.AdminPassword),
        "--RabbitMq:NetworkRecoveryInterval=00:00:01",
        "--Consumer:InitialBackoff=00:00:00.100",
        "--Consumer:MaxBackoff=00:00:00.400",
        "--Consumer:RestartBackoff=00:00:01",
        "--Consumer:RecoveryGracePeriod=00:00:10",
        "--Publisher:InitialBackoff=00:00:00.100",
        "--Publisher:MaxBackoff=00:00:00.200",
        // HostApplicationBuilder reads only the top-level key, not HostOptions:ShutdownTimeout.
        "--shutdownTimeoutSeconds=5",
        "--Serilog:MinimumLevel:Default=Information",
    ];

    public static IHost Consumer(
        RabbitMqFixture fixture, string vhost, string serviceName, string consumer, HandlerBehavior behavior, params string[] extraArgs) =>
        ConsumerWithUser(fixture, vhost, serviceName, consumer, behavior, null, null, extraArgs);

    public static IHost ConsumerWithUser(
        RabbitMqFixture fixture, string vhost, string serviceName, string consumer, HandlerBehavior behavior,
        string? user, string? password, params string[] extraArgs)
    {
        var args = BrokerArgs(fixture, vhost, user, password).Concat(extraArgs).ToArray();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { Args = args, ContentRootPath = AppContext.BaseDirectory });
        builder.AddOrderEventsDefaults(serviceName, args);
        builder.Services.AddSingleton(behavior);
        builder.Services.AddOrderEventsConsumer<RecordingHandler>(consumer);
        return builder.Build();
    }

    public static IHost Publisher(RabbitMqFixture fixture, string vhost, string? user = null, string? password = null, params string[] extraArgs)
    {
        var args = BrokerArgs(fixture, vhost, user, password).Concat(extraArgs).ToArray();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { Args = args, ContentRootPath = AppContext.BaseDirectory });
        builder.AddOrderEventsDefaults("T." + vhost + ".Publisher", args);
        builder.Services.AddOrderEventsPublisher();
        return builder.Build();
    }

    public static OrderCreated NewOrder() => new(Guid.CreateVersion7(), "C-42", 99.90m, "EUR", DateTimeOffset.UtcNow);
}

public static class BrokerAssert
{
    public static async Task DeclareTopologyAsync(RabbitMqFixture fixture, string vhost, params string[] consumers)
    {
        await using var connection = await fixture.ConnectAdminAsync(vhost);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        await TopologyDeclarer.DeclareAllAsync(channel, consumers, TestContext.Current.CancellationToken);
    }

    public static async Task<uint> ReadyCountAsync(RabbitMqFixture fixture, string vhost, string queue)
    {
        await using var connection = await fixture.ConnectAdminAsync(vhost);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        var ok = await channel.QueueDeclarePassiveAsync(queue, TestContext.Current.CancellationToken);
        return ok.MessageCount;
    }

    public static async Task<uint> ConsumerCountAsync(RabbitMqFixture fixture, string vhost, string queue)
    {
        await using var connection = await fixture.ConnectAdminAsync(vhost);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        var ok = await channel.QueueDeclarePassiveAsync(queue, TestContext.Current.CancellationToken);
        return ok.ConsumerCount;
    }
    public static async Task<long> SideEffectCountAsync(string serviceName, string consumer, string? messageId = null)
    {
        var path = SqliteConsumerStore.PathFor(serviceName, consumer);
        if (!File.Exists(path))
        {
            return 0;
        }

        await using var connection = new SqliteConnection("Data Source=" + path + ";Mode=ReadOnly;Pooling=False");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = messageId is null
            ? "SELECT COUNT(*) FROM side_effects;"
            : "SELECT COUNT(*) FROM side_effects WHERE message_id = $m;";
        if (messageId is not null)
        {
            command.Parameters.AddWithValue("$m", messageId);
        }

        try
        {
            return (long)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        }
        catch (SqliteException)
        {
            // Table not created yet: the consumer has not initialized its store.
            return 0;
        }
    }

    public static async Task EventuallyAsync(Func<Task<bool>> condition, string because, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (DateTime.UtcNow < deadline)
        {
            if (await condition())
            {
                return;
            }

            await Task.Delay(200, TestContext.Current.CancellationToken);
        }

        Assert.Fail("Timed out waiting until " + because);
    }

    /// <summary>Publishes raw bytes with confirms (for malformed / duplicate scenarios).</summary>
    public static async Task PublishRawAsync(RabbitMqFixture fixture, string vhost, BasicProperties properties, byte[] body)
    {
        await using var connection = await fixture.ConnectAdminAsync(vhost);
        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true),
            TestContext.Current.CancellationToken);
        await channel.BasicPublishAsync(Topology.Exchange, string.Empty, mandatory: true, properties, body, TestContext.Current.CancellationToken);
    }

    public static BasicProperties RawProperties(string? messageId, string? type) => new()
    {
        Persistent = true,
        MessageId = messageId,
        Type = type,
        ContentType = EventJson.ContentType,
    };
}
