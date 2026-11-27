using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderEvents.Contracts;
using OrderEvents.IntegrationTests.Infrastructure;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.IntegrationTests;

/// <summary>Review findings m4 (publisher gate vs confirm timeout) and m5 (long outage, single subscription).</summary>
public sealed class ResilienceTests(RabbitMqFixture fixture)
{
    [Fact]
    public async Task Waiting_for_the_channel_under_load_never_resets_a_healthy_channel()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Audit);

        // One attempt, short channel wait, generous confirm timeout: calls queued behind hundreds of others
        // give up waiting, while every publish that got the channel is confirmed.
        using var publisherHost = TestHosts.Publisher(
            fixture, vhost, extraArgs: ["--Publisher:ChannelWaitTimeout=00:00:00.300", "--Publisher:AttemptTimeout=00:00:30", "--Publisher:MaxAttempts=1"]);
        await publisherHost.StartAsync(ct);
        var publisher = publisherHost.Services.GetRequiredService<ConfirmingPublisher>();
        await publisher.PublishAsync(TestHosts.NewOrder(), null, ct);

        var burst = Enumerable.Range(0, 1500).Select(async _ =>
        {
            try
            {
                await publisher.PublishAsync(TestHosts.NewOrder(), null, ct);
                return (Exception?)null;
            }
            catch (PublishFailedException ex)
            {
                return ex.InnerException;
            }
        });
        var outcomes = await Task.WhenAll(burst);
        var statistics = publisher.ChannelStatistics;
        await publisherHost.StopAsync(ct);

        var failures = outcomes.Where(e => e is not null).ToList();
        TestContext.Current.SendDiagnosticMessage(
            "Burst: {0} confirmed, {1} busy, channels created {2}, resets {3}",
            outcomes.Length - failures.Count, failures.Count, statistics.Created, statistics.Resets);
        Assert.Contains(outcomes, e => e is null);
        Assert.All(failures, e => Assert.IsType<PublisherBusyException>(e));
        Assert.Equal(0, statistics.Resets);
        Assert.Equal(1, statistics.Created);
    }

    [Fact]
    public async Task Outage_longer_than_the_recovery_grace_period_leaves_exactly_one_subscription()
    {
        fixture.SkipIfUnavailable();
        var ct = TestContext.Current.CancellationToken;
        var vhost = await fixture.CreateVirtualHostAsync();
        await BrokerAssert.DeclareTopologyAsync(fixture, vhost, ConsumerNames.Billing);
        var user = "rec-" + vhost;
        const string password = "rec-test-pw";
        await fixture.CreateUserAsync(vhost, user, password, ".*", ".*", ".*");
        var queue = Topology.QueueFor(ConsumerNames.Billing);
        var service = DeliveryTests.ServiceName(vhost, ConsumerNames.Billing);
        var behavior = new HandlerBehavior();
        using var host = TestHosts.ConsumerWithUser(
            fixture, vhost, service, ConsumerNames.Billing, behavior, user, password,
            "--Consumer:RecoveryGracePeriod=00:00:02", "--Consumer:RestartBackoff=00:00:01");
        await host.StartAsync(ct);
        await BrokerAssert.EventuallyAsync(async () => await BrokerAssert.ConsumerCountAsync(fixture, vhost, queue) == 1, "consumer subscribed");

        // Outage: without permissions every automatic recovery attempt is refused, for longer than the
        // grace period, so the consumer also tries to rebuild its channel on the recovering connection.
        await fixture.ExecAsync($"rabbitmqctl clear_permissions -p {vhost} {user} && rabbitmqctl close_all_connections -p {vhost} 'outage test'");
        await Task.Delay(TimeSpan.FromSeconds(6), ct);
        await fixture.ExecAsync($"rabbitmqctl set_permissions -p {vhost} {user} '.*' '.*' '.*'");

        await BrokerAssert.EventuallyAsync(async () => await BrokerAssert.ConsumerCountAsync(fixture, vhost, queue) >= 1, "consumer back after the outage");

        // Leave time for a late recovery of the discarded channel to show up as a second consumer.
        await Task.Delay(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(1u, await BrokerAssert.ConsumerCountAsync(fixture, vhost, queue));

        using var publisherHost = TestHosts.Publisher(fixture, vhost);
        await publisherHost.StartAsync(ct);
        var published = await publisherHost.Services.GetRequiredService<IEventPublisher>().PublishAsync(TestHosts.NewOrder(), null, ct);
        await publisherHost.StopAsync(ct);
        await BrokerAssert.EventuallyAsync(
            async () => await BrokerAssert.SideEffectCountAsync(service, ConsumerNames.Billing, published.MessageId) == 1, "event processed after the outage");

        await host.StopAsync(ct);
        Assert.Equal(0u, await BrokerAssert.ConsumerCountAsync(fixture, vhost, queue));
        Assert.Equal(1, behavior.CallsFor(published.MessageId));
    }
}
