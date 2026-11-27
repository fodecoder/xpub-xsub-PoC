using System.Security.Principal;
using Microsoft.Extensions.Configuration;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using OrderEvents.Messaging.Security;
using Xunit;

namespace OrderEvents.Messaging.UnitTests;

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class RootEnvironmentGroup
{
    public const string Name = "ORDEREVENTS_ROOT";
}

/// <summary>Tests that change the process-wide ORDEREVENTS_ROOT; serialized on purpose.</summary>
[Collection(RootEnvironmentGroup.Name)]
public sealed class RootEnvironmentTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "oe-root-" + Guid.NewGuid().ToString("N"));
    private readonly string? _previousRoot = Environment.GetEnvironmentVariable(Deployment.RootEnvironmentVariable);

    public RootEnvironmentTests()
    {
        Directory.CreateDirectory(_root);
        Environment.SetEnvironmentVariable(Deployment.RootEnvironmentVariable, _root);
    }

    [Fact]
    public void Credential_store_round_trips_for_the_current_user()
    {
        if (!OperatingSystem.IsWindows())
        {
            Assert.Skip("DPAPI credential files are Windows-only.");
            return;
        }

        var credential = new BrokerCredential("orderevents-billing", "s3cr3t-" + Guid.NewGuid().ToString("N"));
        CredentialStore.Write(credential, [WindowsIdentity.GetCurrent().Name]);

        Assert.True(CredentialStore.Exists(credential.UserName));
        Assert.StartsWith(_root, CredentialStore.PathFor(credential.UserName), StringComparison.OrdinalIgnoreCase);
        Assert.Equal(credential, CredentialStore.Read(credential.UserName));
        Assert.DoesNotContain(credential.Password, credential.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(credential.Password, File.ReadAllText(CredentialStore.PathFor(credential.UserName)), StringComparison.Ordinal);
    }

    [Fact]
    public void Credential_store_reports_missing_file()
    {
        if (!OperatingSystem.IsWindows())
        {
            Assert.Skip("DPAPI credential files are Windows-only.");
            return;
        }

        Assert.Throws<FileNotFoundException>(static () => OperatingSystem.IsWindows() ? CredentialStore.Read("orderevents-nobody") : null);
    }

    [Fact]
    public void Configuration_sources_apply_in_documented_order()
    {
        Directory.CreateDirectory(Deployment.ConfigDirectory);
        File.WriteAllText(
            Path.Combine(Deployment.ConfigDirectory, Deployment.InstallerConfigFile),
            "[RabbitMq]\nHost=ini-host\nAmqpPort=5673\nManagementPort=15673\nVirtualHost=ini-vhost\n");
        File.WriteAllText(
            Path.Combine(Deployment.ConfigDirectory, Deployment.OverrideConfigFile),
            """{ "RabbitMq": { "AmqpPort": 5674, "ManagementPort": 15674, "VirtualHost": "override-vhost" } }""");
        Environment.SetEnvironmentVariable("ORDEREVENTS_RabbitMq__ManagementPort", "15675");
        try
        {
            var builder = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?> { ["RabbitMq:Host"] = "appsettings-host", ["RabbitMq:UserName"] = "appsettings-user" });
            OrderEventsHostingExtensions.AddConfigurationSources(builder, ["--RabbitMq:VirtualHost=cli-vhost"]);
            var configuration = builder.Build();

            Assert.Equal("appsettings-user", configuration["RabbitMq:UserName"]);
            Assert.Equal("ini-host", configuration["RabbitMq:Host"]);
            Assert.Equal("5674", configuration["RabbitMq:AmqpPort"]);
            Assert.Equal("15675", configuration["RabbitMq:ManagementPort"]);
            Assert.Equal("cli-vhost", configuration["RabbitMq:VirtualHost"]);
            (configuration as IDisposable)?.Dispose();
        }
        finally
        {
            Environment.SetEnvironmentVariable("ORDEREVENTS_RabbitMq__ManagementPort", null);
        }
    }

    [Fact]
    public void Configuration_without_config_folder_does_not_fail()
    {
        var builder = new ConfigurationBuilder();
        OrderEventsHostingExtensions.AddConfigurationSources(builder, []);
        Assert.Null(builder.Build()["RabbitMq:Host"]);
    }

    [Fact]
    public void Options_validator_rejects_invalid_ports_and_empty_host()
    {
        var result = new RabbitMqOptionsValidator().Validate(null, new RabbitMqOptions { Host = " ", AmqpPort = 0, ManagementPort = 70000 });

        Assert.True(result.Failed);
        Assert.Equal(3, result.Failures!.Count());
        Assert.True(new RabbitMqOptionsValidator().Validate(null, new RabbitMqOptions()).Succeeded);
    }

    public void Dispose()
    {
        Environment.SetEnvironmentVariable(Deployment.RootEnvironmentVariable, _previousRoot);
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
            // Best effort cleanup of a temp folder.
        }
        catch (UnauthorizedAccessException)
        {
            // The credential file ACL may not include delete for the current user.
        }
    }
}
