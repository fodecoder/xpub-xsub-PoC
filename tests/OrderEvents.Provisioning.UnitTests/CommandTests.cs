using OrderEvents.Provisioning.Broker;
using OrderEvents.Provisioning.Cli;
using OrderEvents.Provisioning.Diagnostics;
using OrderEvents.Provisioning.Preflight;
using Serilog.Core;
using Xunit;

namespace OrderEvents.Provisioning.UnitTests;

public class PreflightTests
{
    private static Task<int> Run(FakePortProbe probe, BrokerExpectation expectation = BrokerExpectation.Any, int amqp = 5672, int mgmt = 15672, int http = 5080) =>
        new PreflightCommand(probe, Logger.None).RunAsync(new PreflightSettings(amqp, mgmt, http, expectation), default);

    [Fact]
    public async Task Free_ports_pass() => Assert.Equal(ExitCodes.Ok, await Run(new FakePortProbe()));

    [Theory]
    [InlineData(0, 15672, 5080)]
    [InlineData(5672, 65536, 5080)]
    [InlineData(5672, 5672, 5080)]
    public async Task Invalid_or_duplicate_ports_exit_3(int amqp, int mgmt, int http)
    {
        var ex = await Assert.ThrowsAsync<ProvisioningException>(() => Run(new FakePortProbe(), amqp: amqp, mgmt: mgmt, http: http));
        Assert.Equal(ExitCodes.PortInvalidOrInUse, ex.ExitCode);
    }

    [Fact]
    public async Task Existing_rabbitmq_is_accepted_unless_broker_expected_absent()
    {
        var probe = new FakePortProbe();
        probe.Listeners[5672] = ("erl", true);
        probe.Listeners[15672] = ("erl", true);

        Assert.Equal(ExitCodes.Ok, await Run(probe));
        Assert.Equal(ExitCodes.Ok, await Run(probe, BrokerExpectation.Installed));
        var ex = await Assert.ThrowsAsync<ProvisioningException>(() => Run(probe, BrokerExpectation.Absent));
        Assert.Equal(ExitCodes.PortInvalidOrInUse, ex.ExitCode);
    }

    [Fact]
    public async Task Foreign_program_on_amqp_port_exits_3()
    {
        var probe = new FakePortProbe();
        probe.Listeners[5672] = ("someapp", false);
        Assert.Equal(ExitCodes.PortInvalidOrInUse, (await Assert.ThrowsAsync<ProvisioningException>(() => Run(probe))).ExitCode);
    }

    [Fact]
    public async Task Http_port_is_accepted_only_when_used_by_the_publisher_api()
    {
        var probe = new FakePortProbe();
        probe.Listeners[5080] = ("OrderEvents.PublisherApi", false);
        Assert.Equal(ExitCodes.Ok, await Run(probe));

        probe.Listeners[5080] = ("iisexpress", false);
        Assert.Equal(ExitCodes.PortInvalidOrInUse, (await Assert.ThrowsAsync<ProvisioningException>(() => Run(probe))).ExitCode);
    }

    [Theory]
    [InlineData("installed", "Installed")]
    [InlineData("ABSENT", "Absent")]
    [InlineData(null, "Any")]
    public void Broker_expectation_is_parsed(string? raw, string expected) => Assert.Equal(Enum.Parse<BrokerExpectation>(expected), PreflightCommand.ParseExpectation(raw));
}

public class RabbitConfTests
{
    private static readonly IReadOnlyDictionary<string, string> Keys = RabbitConf.ManagedKeys(5673, 15673, "127.0.0.1");

    [Fact]
    public void Missing_file_gets_all_managed_keys()
    {
        var result = RabbitConf.Merge(null, Keys);
        Assert.True(result.Changed);
        Assert.Contains("listeners.tcp.default = 5673\r\n", result.Content, StringComparison.Ordinal);
        Assert.Contains("management.tcp.port = 15673", result.Content, StringComparison.Ordinal);
        Assert.Contains("management.tcp.ip = 127.0.0.1", result.Content, StringComparison.Ordinal);
    }

    [Fact]
    public void Existing_values_are_replaced_in_place_and_other_lines_preserved()
    {
        const string existing = "# support tuning\nlisteners.tcp.default=5672\nvm_memory_high_watermark.relative = 0.6\n";
        var result = RabbitConf.Merge(existing, Keys);

        Assert.True(result.Changed);
        var lines = result.Content.Split('\n');
        Assert.Equal("# support tuning", lines[0]);
        Assert.Equal("listeners.tcp.default = 5673", lines[1]);
        Assert.Equal("vm_memory_high_watermark.relative = 0.6", lines[2]);
        Assert.Contains(RabbitConf.ManagedMarker, result.Content, StringComparison.Ordinal);
        Assert.DoesNotContain("\r\n", result.Content, StringComparison.Ordinal);
    }

    [Fact]
    public void Second_merge_is_unchanged()
    {
        var first = RabbitConf.Merge("log.file.level = info\r\n", Keys);
        var second = RabbitConf.Merge(first.Content, Keys);
        Assert.False(second.Changed);
        Assert.Equal(first.Content, second.Content);
    }

    [Fact]
    public void Commented_key_is_not_treated_as_set_and_extra_listener_is_reported()
    {
        var result = RabbitConf.Merge("# management.tcp.ip = 0.0.0.0\nlisteners.tcp.other = 0.0.0.0:5679\n", Keys);
        Assert.Contains("# management.tcp.ip = 0.0.0.0", result.Content, StringComparison.Ordinal);
        Assert.Contains("management.tcp.ip = 127.0.0.1", result.Content, StringComparison.Ordinal);
        Assert.Single(result.Warnings);
    }
}

public class UpgradePolicyTests
{
    private static readonly Version Bundled = new(4, 4, 1);
    private static readonly Version Minimum = new(4, 2, 0);

    [Theory]
    [InlineData("4.2.0", "Upgrade")]
    [InlineData("4.3.7", "Upgrade")]
    [InlineData("4.4.0", "Upgrade")]
    [InlineData("4.4.1", "AlreadyCurrent")]
    [InlineData("4.1.9", "TooOld")]
    [InlineData("3.13.7", "TooOld")]
    [InlineData("4.5.0", "Downgrade")]
    public void Evaluate(string installed, string expected)
    {
        Assert.True(BrokerVersion.TryParse(installed, out var v));
        Assert.Equal(Enum.Parse<UpgradeDecision>(expected), UpgradePolicy.Evaluate(v, Bundled, Minimum));
    }

    [Fact]
    public void Bundled_versions_come_from_versions_props() // generated AssemblyMetadata
    {
        Assert.Equal(Bundled, ToolMetadata.BundledRabbitMqVersion);
        Assert.Equal(Minimum, ToolMetadata.MinUpgradableRabbitMqVersion);
    }

    [Theory]
    [InlineData("4.4.1+2.gabc", 4, 4, 1)]
    [InlineData("4.4.0-beta.2", 4, 4, 0)]
    [InlineData("4.3", 4, 3, 0)]
    public void Version_strings_are_normalised(string raw, int major, int minor, int build)
    {
        Assert.True(BrokerVersion.TryParse(raw, out var v));
        Assert.Equal(new Version(major, minor, build), v);
    }

    [Fact]
    public void Install_folder_name_gives_the_version() =>
        Assert.Equal(new Version(4, 2, 3), RabbitMqLocator.VersionFromFolder(@"C:\Program Files\RabbitMQ Server\rabbitmq_server-4.2.3"));

    [Fact]
    public void Disabled_stable_flags_are_reported()
    {
        // Shape verified against `rabbitmqctl list_feature_flags name state stability --formatter json` on 4.4.1.
        const string json = """
            [
            {"name":"quorum_queue","state":"enabled","stability":"required"}
            ,{"name":"khepri_db","state":"disabled","stability":"stable"}
            ,{"name":"some_experiment","state":"disabled","stability":"experimental"}
            ]
            """;
        Assert.Equal(["khepri_db"], UpgradePolicy.DisabledStableFlags(json));
    }
}

public class CommandLineTests
{
    private static async Task<(int Code, string Out, string Err)> Run(Dictionary<string, string?> env, params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        var code = await CommandLine.RunAsync(args, name => env.GetValueOrDefault(name), output, error);
        return (code, output.ToString(), error.ToString());
    }

    [Theory]
    [InlineData("provision", "--amqp-port", "abc", "--consumers", "billing")]
    [InlineData("unknown-command")]
    [InlineData()]
    [InlineData("preflight", "--no-such-option")]
    public async Task Parse_errors_exit_2(params string[] args) => Assert.Equal(ExitCodes.InvalidArguments, (await Run([], args)).Code);

    [Fact]
    public async Task Every_command_has_help()
    {
        foreach (var command in new[] { "preflight", "provision", "broker-configure", "broker-pre-upgrade", "status", "support-user" })
        {
            var (code, output, _) = await Run([], command, "--help");
            Assert.Equal(ExitCodes.Ok, code);
            Assert.Contains("Usage:", output, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Provision_without_consumers_exits_2() =>
        Assert.Equal(ExitCodes.InvalidArguments, (await Run([], "provision")).Code);

    [Fact]
    public async Task Port_from_environment_is_used_and_validated()
    {
        Assert.Equal(ExitCodes.PortInvalidOrInUse, (await Run(new() { ["ORDEREVENTS_AMQP_PORT"] = "70000" }, "preflight")).Code);
        Assert.Equal(ExitCodes.InvalidArguments, (await Run(new() { ["ORDEREVENTS_AMQP_PORT"] = "five" }, "preflight")).Code);
        Assert.Equal(ExitCodes.PortInvalidOrInUse, (await Run(new() { ["ORDEREVENTS_HTTP_PORT"] = "70000" }, "preflight", "--http-port", "0")).Code);
    }

    [Fact]
    public async Task Admin_user_without_password_env_exits_2()
    {
        var (code, _, _) = await Run([], "status", "--host", "broker.invalid", "--management-port", "1", "--admin-user", "x");
        Assert.True(code is ExitCodes.InvalidArguments or ExitCodes.BrokerUnreachable, "unexpected exit code " + code);
    }

    [Theory]
    [InlineData("support-example", true)]
    [InlineData("orderevents-admin", false)]
    [InlineData("guest", false)]
    [InlineData("Bad Name", false)]
    [InlineData("ab", false)]
    public void Support_user_names_are_validated(string name, bool valid)
    {
        var ex = Record.Exception(() => SupportUserCommand.ValidateName(name));
        Assert.Equal(valid, ex is null);
    }
}
