using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderEvents.Contracts;
using OrderEvents.IntegrationTests.Infrastructure;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.IntegrationTests;

/// <summary>Topology, permissions, publisher failure modes, recovery (scenario f and ADR 0002/0011).</summary>
public sealed class TopologyTests(RabbitMqFixture fixture)
{
    [Fact]
    public async Task Declaring_the_topology_twice_is_idempotent_and_matches_the_consumer_declaration()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        TestContext.Current.SendDiagnosticMessage("Broker version: {0}", fixture.BrokerVersion);
        var vhost = await fixture.CreateVirtualHostAsync();

        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, [.. ConsumerNames.All]);
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, [.. ConsumerNames.All]);

        // The consumer re-declares its queues with the same arguments at startup: no PRECONDITION_FAILED.
        var service = DeliveryTests.ServiceName(vhost, ConsumerNames.Billing);
        using var host = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Billing, new HandlerBehavior());
        await host.StartAsync(ct);
        await PublishOneAsync(vhost, ct);
        await BrokerAssert.EventuallyAsync(async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing) == 1, "consumer works after redeclare");
        await host.StopAsync(ct);

        foreach (var consumer in ConsumerNames.All)
        {
            Assert.Equal(0u, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.DeadLetterQueueFor(consumer)));
        }
    }

    [Fact]
    public async Task Least_privilege_users_from_adr_0002_can_publish_and_consume()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Billing);

        // Exactly the regular expressions recommended to provisioning in ADR 0002.
        var publisherUser = "pub-" + vhost;
        var consumerUser = "billing-" + vhost;
        await fixture.CreateUserAsync(vhost, publisherUser, "pub-test-pw", "^$", @"^orderevents$", "^$");
        await fixture.CreateUserAsync(
            vhost, consumerUser, "billing-test-pw",
            @"^orderevents\.billing(\.dlq)?$",
            @"^orderevents\.billing(\.dlq)?$|^orderevents\.dlx$",
            @"^orderevents\.billing(\.dlq)?$|^orderevents$|^orderevents\.dlx$");

        var service = DeliveryTests.ServiceName(vhost, ConsumerNames.Billing);
        var behavior = new HandlerBehavior();
        using var consumerHost = TestHosts.ConsumerWithUser(fixture, vhost, service, ConsumerNames.Billing, behavior, consumerUser, "billing-test-pw");
        using var publisherHost = TestHosts.Publisher(fixture, vhost, publisherUser, "pub-test-pw");
        await consumerHost.StartAsync(ct);
        await publisherHost.StartAsync(ct);

        var published = await publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct);
        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing, published.MessageId) == 1, "least-privilege consumer processed the event");
        var health = await publisherHost.Services.GetRequiredService<IBrokerHealth>().CheckAsync(ct);
        await consumerHost.StopAsync(ct);
        await publisherHost.StopAsync(ct);

        Assert.True(health.IsHealthy, health.Description);
    }

    [Fact]
    public async Task Publish_without_bound_queues_fails_as_unroutable()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost);

        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);
        var ex = await Assert.ThrowsAsync<PublishFailedException>(
            () => publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct));
        await publisherHost.StopAsync(ct);

        Assert.Equal(PublishFailureReason.Unroutable, ex.Reason);
        Assert.Equal(1, ex.Attempts);
    }

    [Fact]
    public async Task Publish_without_exchange_fails_as_topology_missing_and_health_is_unhealthy()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();

        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);
        var ex = await Assert.ThrowsAsync<PublishFailedException>(
            () => publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct));
        var health = await publisherHost.Services.GetRequiredService<IBrokerHealth>().CheckAsync(ct);
        await publisherHost.StopAsync(ct);

        Assert.Equal(PublishFailureReason.TopologyMissing, ex.Reason);
        Assert.False(health.IsHealthy);
    }

    [Fact]
    public async Task Disabled_warm_up_connects_on_first_publish()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Audit);

        using var publisherHost = TestHosts.Publisher(fixture, vhost, extraArgs: ["--Publisher:WarmUpConnection=false"]);
        await publisherHost.StartAsync(ct);
        await Task.Delay(1000, ct);
        var health = publisherHost.Services.GetRequiredService<IBrokerHealth>();
        var before = await health.CheckAsync(ct);
        await publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct);
        var after = await health.CheckAsync(ct);
        await publisherHost.StopAsync(ct);

        Assert.False(before.IsHealthy, before.Description);
        Assert.True(after.IsHealthy, after.Description);
    }

    [Fact]
    public async Task Reject_publish_overflow_without_max_length_never_nacks_the_publisher()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, [.. ConsumerNames.All]);

        // No consumer runs: every queue accumulates. With x-overflow=reject-publish and no max-length,
        // every publish must still be confirmed (ack), never nacked.
        const int count = 300;
        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);
        var publisher = publisherHost.Services.GetRequiredService<IEventPublisher>();
        var publishes = Enumerable.Range(0, count).Select(_ => publisher.PublishAsync(TestHosts.NewOrder(), null, ct));
        var results = await Task.WhenAll(publishes);
        await publisherHost.StopAsync(ct);

        Assert.All(results, r => Assert.Equal(1, r.Attempts));
        foreach (var consumer in ConsumerNames.All)
        {
            Assert.Equal((uint)count, await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(consumer)));
        }
    }

    [Fact]
    public async Task Consumer_started_before_provisioning_starts_consuming_once_exchanges_exist()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        var service = DeliveryTests.ServiceName(vhost, ConsumerNames.Shipping);
        using var host = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Shipping, new HandlerBehavior());

        // Host start must not block or fail while the exchanges are missing.
        await host.StartAsync(ct);
        await Task.Delay(1500, ct);
        await using (var connection = await fixture.ConnectAdminAsync(vhost))
        await using (var channel = await connection.CreateChannelAsync(cancellationToken: ct))
        {
            await TopologyDeclarer.DeclareExchangesAsync(channel, ct);
        }

        // The consumer declares its own queues once the exchanges exist; wait until it is bound.
        await BrokerAssert.EventuallyAsync(async () =>
        {
            try
            {
                await BrokerAssert.ReadyCountAsync(fixture, vhost, Topology.QueueFor(ConsumerNames.Shipping));
                return true;
            }
            catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
            {
                return false;
            }
        }, "consumer declared its queue");
        await Task.Delay(500, ct);
        await PublishOneAsync(vhost, ct);
        await BrokerAssert.EventuallyAsync(async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Shipping) == 1, "event processed");
        await host.StopAsync(ct);
    }

    [Fact]
    public async Task Consumer_and_publisher_recover_after_the_broker_closes_all_connections()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Audit);
        var service = DeliveryTests.ServiceName(vhost, ConsumerNames.Audit);
        using var consumerHost = TestHosts.Consumer(fixture, vhost, service, ConsumerNames.Audit, new HandlerBehavior());
        using var publisherHost = TestHosts.Publisher(fixture, vhost, extraArgs: ["--Publisher:MaxAttempts=10"]);
        await consumerHost.StartAsync(ct);
        await publisherHost.StartAsync(ct);
        var publisher = publisherHost.Services.GetRequiredService<IEventPublisher>();
        await publisher.PublishAsync(TestHosts.NewOrder(), null, ct);
        await BrokerAssert.EventuallyAsync(async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Audit) == 1, "first event processed");

        // Only this test's virtual host: other tests run in parallel on the same node.
        await fixture.CloseConnectionsAsync(vhost);

        // The publisher retries across the recovery window (MaxAttempts=10, 1 s recovery interval).
        await publisher.PublishAsync(TestHosts.NewOrder(), null, ct);
        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Audit) == 2, "event after recovery processed", TimeSpan.FromSeconds(45));
        await consumerHost.StopAsync(ct);
        await publisherHost.StopAsync(ct);
    }

    private async Task PublishOneAsync(string vhost, CancellationToken ct)
    {
        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);
        await publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct);
        await publisherHost.StopAsync(ct);
    }
}
