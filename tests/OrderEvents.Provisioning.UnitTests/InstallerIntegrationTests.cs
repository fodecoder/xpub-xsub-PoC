using OrderEvents.Provisioning.Broker;
using OrderEvents.Provisioning.Preflight;
using Serilog.Core;
using Xunit;

namespace OrderEvents.Provisioning.UnitTests;

public class RabbitMqBaseResolutionTests
{
    private const string AppData = @"C:\Users\admin\AppData\Roaming";

    private static readonly ErlsrvRegistration Service = new(
        @"HKEY_LOCAL_MACHINE\SOFTWARE\Ericsson\Erlang\ErlSrv\1.1\RabbitMQ",
        ["ERL_LIBS=C:\\x", "RABBITMQ_BASE=C:\\ProgramData\\RabbitMQ"],
        string.Empty);

    [Fact]
    public void Explicit_option_wins()
    {
        var (path, source) = RabbitMqLocator.ResolveBase(@"D:\rmq", @"E:\machine", () => Service, AppData);
        Assert.Equal(@"D:\rmq", path);
        Assert.Equal("--rabbitmq-base", source);
    }

    [Fact]
    public void Machine_variable_comes_before_the_service_registration()
    {
        var (path, source) = RabbitMqLocator.ResolveBase(null, @"E:\machine", () => Service, AppData);
        Assert.Equal(@"E:\machine", path);
        Assert.Contains("machine environment", source, StringComparison.Ordinal);
    }

    [Fact]
    public void Service_registration_comes_before_appdata()
    {
        var (path, source) = RabbitMqLocator.ResolveBase(null, null, () => Service, AppData);
        Assert.Equal(@"C:\ProgramData\RabbitMQ", path);
        Assert.Contains("erlsrv", source, StringComparison.Ordinal);
    }

    [Fact]
    public void Falls_back_to_appdata_of_current_user()
    {
        var (path, source) = RabbitMqLocator.ResolveBase("", "", () => null, AppData);
        Assert.Equal(@"C:\Users\admin\AppData\Roaming\RabbitMQ", path);
        Assert.Contains("APPDATA", source, StringComparison.Ordinal);
    }

    [Fact]
    public void Registration_without_usable_values_falls_back_to_appdata()
    {
        var empty = new ErlsrvRegistration("k", ["ERL_LIBS=C:\\x"], "-boot start_sasl");
        Assert.Equal(@"C:\Users\admin\AppData\Roaming\RabbitMQ", RabbitMqLocator.ResolveBase(null, null, () => empty, AppData).Base);
    }

    [Theory]
    [InlineData(@"-rabbit enabled_plugins_file \""C:/Users/admin/AppData/Roaming/RabbitMQ/enabled_plugins\"" -rabbit plugins_dir x", @"C:\Users\admin\AppData\Roaming\RabbitMQ")]
    [InlineData(@"-rabbit enabled_plugins_file ""D:\rmq\enabled_plugins""", @"D:\rmq")]
    [InlineData(@"-mnesia dir \""C:/ProgramData/RabbitMQ/db/rabbit@HOST-mnesia\""", @"C:\ProgramData\RabbitMQ")]
    [InlineData(@"-boot start_sasl", null)]
    public void Base_is_derived_from_service_arguments(string args, string? expected) =>
        Assert.Equal(expected, new ErlsrvRegistration("k", [], args).RabbitMqBase());

    [Fact]
    public void Env_entry_is_case_insensitive_and_quotes_are_removed() =>
        Assert.Equal(@"C:\Data\RabbitMQ", new ErlsrvRegistration("k", ["rabbitmq_base=\"C:/Data/RabbitMQ/\""], string.Empty).RabbitMqBase());
}

public class PreflightUpgradeTests
{
    [Theory]
    [InlineData("installed")]
    [InlineData(null)]
    public async Task Upgrade_or_modify_with_our_publisher_and_rabbitmq_on_the_ports_passes(string? expected)
    {
        var probe = new FakePortProbe();
        probe.Listeners[5672] = ("erl", true);
        probe.Listeners[15672] = ("erl", true);
        probe.Listeners[5080] = ("OrderEvents.PublisherApi", false);

        var code = await new PreflightCommand(probe, Logger.None)
            .RunAsync(new PreflightSettings(5672, 15672, 5080, PreflightCommand.ParseExpectation(expected)), TestContext.Current.CancellationToken);
        Assert.Equal(ExitCodes.Ok, code);
    }

    [Fact]
    public async Task Upgrade_fails_when_a_foreign_program_holds_the_http_port()
    {
        var probe = new FakePortProbe();
        probe.Listeners[5672] = ("erl", true);
        probe.Listeners[15672] = ("erl", true);
        probe.Listeners[5080] = ("nginx", false);

        var ex = await Assert.ThrowsAsync<ProvisioningException>(() => new PreflightCommand(probe, Logger.None)
            .RunAsync(new PreflightSettings(5672, 15672, 5080, BrokerExpectation.Installed), TestContext.Current.CancellationToken));
        Assert.Equal(ExitCodes.PortInvalidOrInUse, ex.ExitCode);
    }
}
