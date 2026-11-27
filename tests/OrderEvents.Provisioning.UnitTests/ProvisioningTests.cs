using System.Text.RegularExpressions;
using OrderEvents.Contracts;
using OrderEvents.Messaging.Security;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Provision;
using OrderEvents.Provisioning.Security;
using Serilog.Core;
using Xunit;

namespace OrderEvents.Provisioning.UnitTests;

public class PermissionRulesTests
{
    [Fact]
    public void Publisher_can_only_write_the_fanout_exchange()
    {
        var p = PermissionRules.Publisher();
        Assert.Equal("^$", p.Configure);
        Assert.Equal("^$", p.Read);
        Assert.Matches(p.Write, "orderevents");
        Assert.DoesNotMatch(p.Write, "orderevents.dlx");
        Assert.DoesNotMatch(p.Write, "orderevents.billing");
    }

    [Theory]
    [InlineData("orderevents.billing", true, true, true)]
    [InlineData("orderevents.billing.dlq", true, true, true)]
    [InlineData("orderevents.dlx", false, true, true)]
    [InlineData("orderevents", false, false, true)]
    [InlineData("orderevents.shipping", false, false, false)]
    [InlineData("orderevents.billingx", false, false, false)]
    [InlineData("xorderevents.billing", false, false, false)]
    public void Consumer_permissions_are_limited_to_own_queues(string resource, bool configure, bool write, bool read)
    {
        var p = PermissionRules.Consumer("billing");
        Assert.Equal(configure, Regex.IsMatch(resource, p.Configure));
        Assert.Equal(write, Regex.IsMatch(resource, p.Write));
        Assert.Equal(read, Regex.IsMatch(resource, p.Read));
    }

    [Fact]
    public void Consumer_names_with_dash_are_escaped_correctly()
    {
        var p = PermissionRules.Consumer("audit-eu");
        Assert.Matches(p.Configure, "orderevents.audit-eu.dlq");
        Assert.DoesNotMatch(p.Configure, "orderevents.audit");
    }
}

public class ConsumerListTests
{
    [Theory]
    [InlineData("billing,shipping,audit", new[] { "billing", "shipping", "audit" })]
    [InlineData(" Billing ; shipping  billing ", new[] { "billing", "shipping" })]
    [InlineData("", new string[0])]
    [InlineData(null, new string[0])]
    public void Parse_normalises_and_deduplicates(string? raw, string[] expected) =>
        Assert.Equal(expected, ConsumerList.Parse(raw));

    [Theory]
    [InlineData("billing,ship ping!")]
    [InlineData("billing,ship_ping")]
    public void Parse_rejects_invalid_names_with_exit_code_2(string raw)
    {
        var ex = Assert.Throws<ProvisioningException>(() => ConsumerList.Parse(raw));
        Assert.Equal(ExitCodes.InvalidArguments, ex.ExitCode);
    }

    [Fact]
    public void Unselected_includes_known_and_discovered_consumers()
    {
        Assert.Equal(["audit", "fraud", "shipping"], ConsumerList.Unselected(["billing"], ["fraud", "billing"]));
    }

    [Theory]
    [InlineData("orderevents.billing", true, "billing")]
    [InlineData("orderevents.billing.dlq", false, "")]
    [InlineData("orderevents.dlx", false, "")]
    [InlineData("other.billing", false, "")]
    public void Consumer_is_recognised_from_main_queue_name(string queue, bool expected, string consumer)
    {
        Assert.Equal(expected, TopologyDefinition.TryGetConsumerFromQueue(queue, out var c));
        Assert.Equal(consumer, c);
    }
}

public class PlannerTests
{
    private const string Me = @"PC\demo";

    private static DesiredState Desired(string[] consumers, string[]? remove = null, bool force = false, bool disableGuest = false) =>
        DesiredState.For(consumers, remove ?? [], AccountMode.CurrentUser, Me, force, disableGuest);

    private static async Task<(FakeManagementClient Broker, FakeSecretStore Secrets, FakeAmqp Amqp, ProvisionPlan Plan, ExecutionResult Result)> RunAsync(
        DesiredState desired, FakeManagementClient? broker = null, FakeSecretStore? secrets = null, FakeAmqp? amqp = null)
    {
        broker ??= new FakeManagementClient();
        secrets ??= new FakeSecretStore();
        amqp ??= new FakeAmqp(broker);
        var executor = new ProvisionExecutor(broker, new BrokerCredential("orderevents-admin", "x"), secrets, new SequencePasswords(), amqp, Logger.None);
        var plan = ProvisionPlanner.Plan(desired, await executor.ReadSnapshotAsync(desired, default));
        var result = await executor.ApplyAsync(desired, plan, default);
        return (broker, secrets, amqp, plan, result);
    }

    [Fact]
    public async Task First_run_creates_everything_and_second_run_changes_nothing()
    {
        var desired = Desired(["billing", "shipping", "audit"]);
        var (broker, secrets, amqp, first, _) = await RunAsync(desired);

        Assert.Contains(first.Actions, a => a is CreateVhost);
        Assert.Equal(6, first.Actions.OfType<DeclareQueue>().Count());
        Assert.Equal(6, first.Actions.OfType<CreateBinding>().Count());
        Assert.Equal(4, first.Actions.OfType<SetUserPassword>().Count());
        Assert.Equal("quorum", broker.Queues["orderevents.billing"].Arguments["x-queue-type"]);
        Assert.Equal("orderevents.dlx", broker.Queues["orderevents.billing"].Arguments["x-dead-letter-exchange"]);
        Assert.Equal("billing", broker.Queues["orderevents.billing"].Arguments["x-dead-letter-routing-key"]);
        Assert.Equal("quorum", broker.Queues["orderevents.billing.dlq"].Arguments["x-queue-type"]);
        Assert.Equal(broker.Passwords["orderevents-billing"], secrets.Read("orderevents-billing").Password);
        Assert.Equal([Me], secrets.Files["orderevents-publisher"].Readers);

        var writes = broker.Writes;
        var (_, _, _, second, result) = await RunAsync(desired, broker, secrets, amqp);
        Assert.Empty(second.Actions);
        Assert.Empty(second.Conflicts);
        Assert.Equal(0, result.Applied);
        Assert.Equal(writes, broker.Writes);
    }

    [Fact]
    public async Task Dead_letter_queue_is_declared_before_its_main_queue()
    {
        var (_, _, _, plan, _) = await RunAsync(Desired(["billing"]));
        var names = plan.Actions.OfType<DeclareQueue>().Select(q => q.Queue.Name).ToList();
        Assert.Equal(["orderevents.billing.dlq", "orderevents.billing"], names);
    }

    [Fact]
    public async Task Existing_user_with_matching_credential_keeps_its_password()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        var before = broker.Passwords["orderevents-billing"];

        await RunAsync(Desired(["billing"]), broker, secrets, amqp);
        Assert.Equal(before, broker.Passwords["orderevents-billing"]);
    }

    [Fact]
    public async Task Missing_credential_file_resets_the_password()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        secrets.Delete("orderevents-billing");

        var (_, _, _, plan, _) = await RunAsync(Desired(["billing"]), broker, secrets, amqp);
        var reset = Assert.Single(plan.Actions.OfType<SetUserPassword>());
        Assert.Equal(PasswordReason.CredentialMissing, reset.Reason);
        Assert.Equal(broker.Passwords["orderevents-billing"], secrets.Read("orderevents-billing").Password);
    }

    [Fact]
    public async Task Password_changed_on_the_broker_is_detected_and_reset()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        broker.Passwords["orderevents-billing"] = "changed-by-hand";

        var (_, _, _, plan, _) = await RunAsync(Desired(["billing"]), broker, secrets, amqp);
        Assert.Equal(PasswordReason.CredentialOutOfSync, Assert.Single(plan.Actions.OfType<SetUserPassword>()).Reason);
    }

    [Fact]
    public async Task Changed_account_mode_rewrites_acl_without_rotating()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        var before = broker.Passwords["orderevents-billing"];
        var serviceMode = DesiredState.For(["billing"], [], AccountMode.Service, Me, false, false);

        var (_, _, _, plan, _) = await RunAsync(serviceMode, broker, secrets, amqp);
        Assert.Equal(2, plan.Actions.OfType<RewriteCredentialAcl>().Count());
        Assert.Empty(plan.Actions.OfType<SetUserPassword>());
        Assert.Equal(before, secrets.Read("orderevents-billing").Password);
        Assert.Equal([@"NT SERVICE\OrderEvents.Billing"], secrets.Files["orderevents-billing"].Readers);
    }

    [Fact]
    public void Queue_with_different_arguments_is_a_conflict_not_a_change()
    {
        var desired = Desired(["billing"]);
        var snapshot = BrokerSnapshot.Empty with
        {
            VirtualHostExists = true,
            Queues = [new Management.QueueInfo("orderevents.billing", "classic", true, false, new Dictionary<string, string>(), 5, 5, 0, 0)],
        };

        var plan = ProvisionPlanner.Plan(desired, snapshot);
        Assert.Contains(plan.Conflicts, c => c.Contains("orderevents.billing", StringComparison.Ordinal) && c.Contains("type=classic", StringComparison.Ordinal));
        Assert.DoesNotContain(plan.Actions, a => a is DeclareQueue d && d.Queue.Name == "orderevents.billing");
    }

    [Fact]
    public async Task Removing_an_idle_consumer_deletes_queues_user_and_credential()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing", "shipping"]));

        var (_, _, _, plan, result) = await RunAsync(Desired(["shipping"], remove: ["billing", "audit"]), broker, secrets, amqp);
        Assert.Contains(plan.Actions, a => a is DeleteBinding);
        Assert.False(broker.Queues.ContainsKey("orderevents.billing"));
        Assert.False(broker.Queues.ContainsKey("orderevents.billing.dlq"));
        Assert.False(broker.Users.ContainsKey("orderevents-billing"));
        Assert.False(secrets.Exists("orderevents-billing"));
        Assert.True(broker.Queues.ContainsKey("orderevents.shipping"));
        Assert.Empty(result.Retained);
    }

    [Fact]
    public async Task Non_empty_queue_of_removed_consumer_is_kept_with_its_dlq_user_and_credential()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        broker.SetMessages("orderevents.billing", 3);

        var (_, _, _, plan, result) = await RunAsync(Desired([], remove: ["billing"]), broker, secrets, amqp);
        Assert.Single(plan.Retained);
        Assert.Contains(plan.Actions, a => a is DeleteBinding);
        Assert.True(broker.Queues.ContainsKey("orderevents.billing"));
        Assert.True(broker.Queues.ContainsKey("orderevents.billing.dlq"));
        Assert.True(broker.Users.ContainsKey("orderevents-billing"));
        Assert.True(secrets.Exists("orderevents-billing"));
        Assert.DoesNotContain(broker.Bindings, b => b.Source == Topology.Exchange && b.Destination == "orderevents.billing");
        Assert.NotEmpty(result.Retained);
    }

    [Fact]
    public async Task Stale_statistics_do_not_cause_deletion_because_amqp_counts_win()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        // Management statistics say 0 (lagging), the queue itself reports 2 messages.
        amqp.Counts["orderevents.billing"] = new QueueCounts(2, 0);

        var (_, _, _, plan, result) = await RunAsync(Desired([], remove: ["billing"]), broker, secrets, amqp);
        Assert.Contains(plan.Actions, a => a is DeleteQueue);
        Assert.True(broker.Queues.ContainsKey("orderevents.billing"));
        Assert.True(broker.Queues.ContainsKey("orderevents.billing.dlq"));
        Assert.True(broker.Users.ContainsKey("orderevents-billing"));
        Assert.Contains("billing", result.RetainedConsumers);

        // The verification pass must accept the retention instead of failing with exit 7.
        Assert.True(ProvisionCommand.IsExpectedRetention(new DeleteQueue("billing", "orderevents.billing", 0, false), result.RetainedConsumers));
        Assert.False(ProvisionCommand.IsExpectedRetention(new DeleteQueue("audit", "orderevents.audit", 0, false), result.RetainedConsumers));
    }

    [Fact]
    public async Task Queue_with_connected_consumer_is_kept()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        broker.SetMessages("orderevents.billing", 0, consumers: 1);

        var (_, _, _, plan, _) = await RunAsync(Desired([], remove: ["billing"]), broker, secrets, amqp);
        Assert.Contains(plan.Retained, r => r.Contains("connected consumer", StringComparison.Ordinal));
        Assert.True(broker.Queues.ContainsKey("orderevents.billing"));
    }

    [Fact]
    public async Task Force_deletes_non_empty_queues()
    {
        var (broker, secrets, amqp, _, _) = await RunAsync(Desired(["billing"]));
        broker.SetMessages("orderevents.billing", 3);
        amqp.Counts["orderevents.billing"] = new QueueCounts(3, 0);

        await RunAsync(Desired([], remove: ["billing"], force: true), broker, secrets, amqp);
        Assert.False(broker.Queues.ContainsKey("orderevents.billing"));
        Assert.False(broker.Users.ContainsKey("orderevents-billing"));
    }

    [Fact]
    public async Task Guest_is_deleted_only_when_requested()
    {
        var broker = new FakeManagementClient();
        broker.Users["guest"] = new Management.UserInfo("guest", ["administrator"], string.Empty, string.Empty);

        await RunAsync(Desired(["billing"]), broker);
        Assert.True(broker.Users.ContainsKey("guest"));

        await RunAsync(Desired(["billing"], disableGuest: true), broker);
        Assert.False(broker.Users.ContainsKey("guest"));
    }
}

public class CredentialReaderTests
{
    [Theory]
    [InlineData("service", "Service")]
    [InlineData("CURRENT-USER", "CurrentUser")]
    [InlineData("none", "None")]
    [InlineData(null, "Service")]
    public void Parse_accepts_documented_values(string? raw, string expected) => Assert.Equal(Enum.Parse<AccountMode>(expected), CredentialReaders.Parse(raw));

    [Fact]
    public void Parse_rejects_unknown_value_with_exit_code_2() =>
        Assert.Equal(ExitCodes.InvalidArguments, Assert.Throws<ProvisioningException>(() => CredentialReaders.Parse("everyone")).ExitCode);

    [Fact]
    public void Service_mode_uses_virtual_service_accounts()
    {
        Assert.Equal([@"NT SERVICE\OrderEvents.PublisherApi"], CredentialReaders.ForPublisher(AccountMode.Service, "x"));
        Assert.Equal([@"NT SERVICE\OrderEvents.Shipping"], CredentialReaders.ForConsumer(AccountMode.Service, "shipping", "x"));
        Assert.Empty(CredentialReaders.ForAdmin(AccountMode.Service, "x"));
        Assert.Empty(CredentialReaders.ForConsumer(AccountMode.None, "shipping", "x"));
    }

    [Fact]
    public void Generated_passwords_are_long_and_distinct()
    {
        var generator = new RandomPasswordGenerator();
        var a = generator.Generate();
        Assert.True(a.Length >= 32);
        Assert.NotEqual(a, generator.Generate());
        Assert.Matches("^[A-Za-z0-9]+$", a);
    }
}
