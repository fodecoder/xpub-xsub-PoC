using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderEvents.Contracts;
using OrderEvents.IntegrationTests.Infrastructure;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.IntegrationTests;

/// <summary>Happy path, crash/recovery and duplicates (scenarios a, b, e).</summary>
public sealed class DeliveryTests(RabbitMqFixture fixture)
{
    [Fact]
    public async Task Published_event_reaches_every_consumer_once_and_is_acked()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, [.. ConsumerNames.All]);

        var behaviors = ConsumerNames.All.ToDictionary(c => c, _ => new HandlerBehavior());
        var hosts = ConsumerNames.All.Select(c => TestHosts.Consumer(fixture, vhost, ServiceName(vhost, c), c, behaviors[c])).ToList();
        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        try
        {
            foreach (var host in hosts)
            {
                await host.StartAsync(ct);
            }

            await publisherHost.StartAsync(ct);
            var published = await publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), "corr-a", ct);
            Assert.Equal(1, published.Attempts);

            foreach (var consumer in ConsumerNames.All)
            {
                await BrokerAssert.EventuallyAsync(
                    async () => await BrokerAssert.SideEffectCountAsync(ServiceName(vhost, consumer), consumer) == 1,
                    consumer + " applied the side effect");
            }
        }
        finally
        {
            foreach (var host in hosts)
            {
                await host.StopAsync(ct);
                host.Dispose();
            }

            await publisherHost.StopAsync(ct);
        }

        foreach (var consumer in ConsumerNames.All)
        {
            Assert.Equal(1, behaviors[consumer].TotalCalls);
            Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(consumer)));
            Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.DeadLetterQueueFor(consumer)));
        }
    }

    [Fact]
    public async Task Stopped_consumer_gets_the_backlog_after_restart_without_duplicates()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Billing);
        var service = ServiceName(vhost, ConsumerNames.Billing);
        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);
        var publisher = publisherHost.Services.GetRequiredService<IEventPublisher>();

        var first = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Billing, new HandlerBehavior());
        await first.StartAsync(ct);
        await publisher.PublishAsync(TestHosts.NewOrder(), null, ct);
        await BrokerAssert.EventuallyAsync(async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing) == 1, "first event processed");
        await first.StopAsync(ct);
        first.Dispose();

        const int backlog = 20;
        for (var i = 0; i < backlog; i++)
        {
            await publisher.PublishAsync(TestHosts.NewOrder(), null, ct);
        }

        Assert.Equal((uint)backlog, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Billing)));

        var behavior = new HandlerBehavior();
        using var second = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Billing, behavior);
        await second.StartAsync(ct);
        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing) == backlog + 1, "backlog processed");
        await second.StopAsync(ct);
        await publisherHost.StopAsync(ct);

        Assert.Equal(backlog, behavior.TotalCalls);
        Assert.Equal(backlog + 1, await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing));
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Billing)));
    }

    [Fact]
    public async Task Handler_interrupted_by_shutdown_rolls_back_and_the_message_is_redelivered_once()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Billing);
        var service = ServiceName(vhost, ConsumerNames.Billing);
        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocking = new HandlerBehavior
        {
            BeforeWrite = async (_, _, token) =>
            {
                started.TrySetResult();
                await Task.Delay(Timeout.Infinite, token);
            },
        };

        // Short shutdown timeout: the in-flight handler is aborted, as on a service stop that
        // overruns, and nothing is acked.
        var crashed = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Billing, blocking, "--shutdownTimeoutSeconds=1");
        await crashed.StartAsync(ct);
        var published = await publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        await crashed.StopAsync(ct);
        crashed.Dispose();

        Assert.Equal(0, await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing));
        Assert.Equal(1u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Billing)));

        var behavior = new HandlerBehavior();
        using var restarted = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Billing, behavior);
        await restarted.StartAsync(ct);
        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing, published.MessageId) == 1, "redelivered event processed");
        await restarted.StopAsync(ct);
        await publisherHost.StopAsync(ct);

        Assert.Equal(1, behavior.CallsFor(published.MessageId));

        // Documents the broker behaviour observed for ADR 0002/0012: how a channel closed with an
        // unacked message counts towards the quorum queue delivery limit.
        TestContext.Current.SendDiagnosticMessage(
            "x-delivery-count after an aborted delivery: {0}", string.Join(",", behavior.ObservedDeliveryCounts));
    }

    [Fact]
    public async Task Duplicate_message_id_produces_one_side_effect()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Audit);
        var service = ServiceName(vhost, ConsumerNames.Audit);
        var behavior = new HandlerBehavior();
        using var host = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Audit, behavior);
        await host.StartAsync(ct);

        var messageId = Guid.CreateVersion7().ToString("D");
        var body = EventJson.Serialize(TestHosts.NewOrder());
        await BrokerAssert.PublishRawAsync(fixture, vhost, BrokerAssert.RawProperties(messageId, EventTypes.OrderCreated), body);
        await BrokerAssert.PublishRawAsync(fixture, vhost, BrokerAssert.RawProperties(messageId, EventTypes.OrderCreated), body);
        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Audit)) == 0
                && await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Audit) == 1,
            "both copies consumed");

        // Give a wrongly processed second copy time to show up before asserting.
        await Task.Delay(500, ct);
        await host.StopAsync(ct);

        Assert.Equal(1, await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Audit, messageId));
        Assert.Equal(1, behavior.CallsFor(messageId));
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Audit)));
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.DeadLetterQueueFor(ConsumerNames.Audit)));
    }

    [Fact]
    public async Task Publishing_the_same_event_twice_produces_one_side_effect_per_consumer()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Billing, ConsumerNames.Shipping);
        var billing = ServiceName(vhost, ConsumerNames.Billing);
        var shipping = ServiceName(vhost, ConsumerNames.Shipping);
        var billingBehavior = new HandlerBehavior();
        using var billingHost = TestHosts.Consumer(fixture, vhost, billing, ConsumerNames.Billing, billingBehavior);
        using var shippingHost = TestHosts.Consumer(fixture, vhost, shipping, ConsumerNames.Shipping, new HandlerBehavior());
        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await billingHost.StartAsync(ct);
        await shippingHost.StartAsync(ct);
        await publisherHost.StartAsync(ct);
        var publisher = publisherHost.Services.GetRequiredService<IEventPublisher>();

        // Simulates an HTTP client retrying after a 503 whose event had in fact reached the queues.
        var order = TestHosts.NewOrder();
        var first = await publisher.PublishAsync(order, "corr-1", ct);
        var retry = await publisher.PublishAsync(order, "corr-2", ct);
        Assert.Equal(first.MessageId, retry.MessageId);

        // A different order with an explicit id, and the same order with another explicit id: both new.
        var explicitIds = await publisher.PublishAsync(TestHosts.NewOrder(), null, "explicit-1", ct);
        var sameOrderOtherId = await publisher.PublishAsync(order, null, "explicit-2", ct);
        Assert.Equal("explicit-1", explicitIds.MessageId);

        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Billing)) == 0
                && await BrokerAssert.SideEffectCountAsync(billing, ConsumerNames.Billing) == 3
                && await BrokerAssert.SideEffectCountAsync(shipping, ConsumerNames.Shipping) == 3,
            "all copies consumed");
        await Task.Delay(500, ct);
        await billingHost.StopAsync(ct);
        await shippingHost.StopAsync(ct);
        await publisherHost.StopAsync(ct);

        foreach (var (service, consumer) in new[] { (billing, ConsumerNames.Billing), (shipping, ConsumerNames.Shipping) })
        {
            Assert.Equal(1, await BrokerAssert.SideEffectCountAsync(service, consumer, first.MessageId));
            Assert.Equal(1, await BrokerAssert.SideEffectCountAsync(service, consumer, sameOrderOtherId.MessageId));
            Assert.Equal(3, await BrokerAssert.SideEffectCountAsync(service, consumer));
        }

        Assert.Equal(1, billingBehavior.CallsFor(first.MessageId));
    }

    internal static string ServiceName(string vhost, string consumer) => "T." + vhost + "." + consumer;
}
