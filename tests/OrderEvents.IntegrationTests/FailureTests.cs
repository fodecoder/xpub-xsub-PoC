using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderEvents.Contracts;
using OrderEvents.IntegrationTests.Infrastructure;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.IntegrationTests;

/// <summary>Transient retries and dead-lettering (scenarios c, d).</summary>
public sealed class FailureTests(RabbitMqFixture fixture)
{
    [Fact]
    public async Task Transient_failures_are_retried_in_process_then_succeed()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var (vhost, service) = await PrepareAsync(ConsumerNames.Shipping);
        var behavior = new HandlerBehavior
        {
            BeforeWrite = (_, attempt, _) => attempt <= 2
                ? throw new TimeoutException("simulated transient failure " + attempt)
                : Task.CompletedTask,
        };

        using var host = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Shipping, behavior, "--Consumer:MaxAttempts=3");
        await host.StartAsync(ct);
        var published = await PublishAsync(vhost, ct);
        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Shipping) == 1, "event processed after retries");
        await host.StopAsync(ct);

        Assert.Equal(3, behavior.CallsFor(published.MessageId));
        Assert.Equal(1, await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Shipping, published.MessageId));
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Shipping)));
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.DeadLetterQueueFor(ConsumerNames.Shipping)));
    }

    [Fact]
    public async Task Always_failing_handler_sends_the_message_to_the_dlq_after_max_attempts()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var (vhost, service) = await PrepareAsync(ConsumerNames.Billing);
        var behavior = new HandlerBehavior { BeforeWrite = (_, _, _) => throw new InvalidOperationException("always fails") };

        using var host = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Billing, behavior, "--Consumer:MaxAttempts=2");
        await host.StartAsync(ct);
        var published = await PublishAsync(vhost, ct);
        await WaitForDeadLetterAsync(vhost, ConsumerNames.Billing, 1);
        await host.StopAsync(ct);

        Assert.Equal(2, behavior.CallsFor(published.MessageId));
        Assert.Equal(0, await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing));
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Billing)));
    }

    [Fact]
    public async Task Permanent_exception_goes_to_the_dlq_without_retries()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var (vhost, service) = await PrepareAsync(ConsumerNames.Audit);
        var behavior = new HandlerBehavior { BeforeWrite = (_, _, _) => throw new PermanentMessageException("invalid business data") };

        using var host = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Audit, behavior, "--Consumer:MaxAttempts=5");
        await host.StartAsync(ct);
        var published = await PublishAsync(vhost, ct);
        await WaitForDeadLetterAsync(vhost, ConsumerNames.Audit, 1);
        await host.StopAsync(ct);

        Assert.Equal(1, behavior.CallsFor(published.MessageId));
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Audit)));
    }

    [Fact]
    public async Task Malformed_unknown_type_and_missing_id_messages_go_to_the_dlq_without_calling_the_handler()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var (vhost, service) = await PrepareAsync(ConsumerNames.Billing);
        var behavior = new HandlerBehavior();

        using var host = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Billing, behavior);
        await host.StartAsync(ct);
        var valid = EventJson.Serialize(TestHosts.NewOrder());
        await BrokerAssert.PublishRawAsync(fixture, vhost, BrokerAssert.RawProperties("m-malformed", EventTypes.OrderCreated), Encoding.UTF8.GetBytes("{not json"));
        await BrokerAssert.PublishRawAsync(fixture, vhost, BrokerAssert.RawProperties("m-unknown", "orderevents.unknown.v1"), valid);
        await BrokerAssert.PublishRawAsync(fixture, vhost, BrokerAssert.RawProperties(null, EventTypes.OrderCreated), valid);
        await WaitForDeadLetterAsync(vhost, ConsumerNames.Billing, 3);
        await host.StopAsync(ct);

        Assert.Equal(0, behavior.TotalCalls);
        Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Billing)));
    }

    private async Task<(string Vhost, string Service)> PrepareAsync(string consumer)
    {
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, consumer);
        return (vhost, DeliveryTests.ServiceName(vhost, consumer));
    }

    private async Task<PublishedEvent> PublishAsync(string vhost, CancellationToken ct)
    {
        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);
        var published = await publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct);
        await publisherHost.StopAsync(ct);
        return published;
    }

    private Task WaitForDeadLetterAsync(string vhost, string consumer, uint expected) =>
        BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.DeadLetterQueueFor(consumer)) == expected,
            expected + " message(s) in " + Topology.DeadLetterQueueFor(consumer));
}
