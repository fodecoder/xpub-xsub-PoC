using Microsoft.Data.Sqlite;
using OrderEvents.Contracts;
using OrderEvents.IntegrationTests.Infrastructure;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;
using Xunit;

[assembly: AssemblyFixture(typeof(RabbitMqFixture))]

namespace OrderEvents.IntegrationTests.Infrastructure;

/// <summary>
/// One RabbitMQ container for the whole run; every test gets its own virtual host, so tests are
/// isolated (the exchange is a fanout) and can run in parallel. ORDEREVENTS_ROOT points to a temp
/// folder for the whole process; tests use distinct service names, hence distinct data folders.
/// </summary>
public sealed class RabbitMqFixture : IAsyncLifetime
{
    public const string Image = "rabbitmq:4.4-management";

    // Test-only credentials of a throw-away container; not a secret.
    public const string AdminUser = "oe-test-admin";
    public const string AdminPassword = "oe-test-admin-pw";

    private RabbitMqContainer? _container;

    public RabbitMqFixture()
    {
        Root = Path.Combine(Path.GetTempPath(), "oe-it-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Root);
        Environment.SetEnvironmentVariable(Deployment.RootEnvironmentVariable, Root);
    }

    public string Root { get; }

    public string? SkipReason { get; private set; }

    public string Host => Container.Hostname;

    public int AmqpPort => Container.GetMappedPublicPort(5672);

    public string BrokerVersion { get; private set; } = "unknown";

    private RabbitMqContainer Container => _container ?? throw new InvalidOperationException(SkipReason);

    public async ValueTask InitializeAsync()
    {
        try
        {
            _container = new RabbitMqBuilder(Image).WithUsername(AdminUser).WithPassword(AdminPassword).Build();
            await _container.StartAsync();
            var version = await _container.ExecAsync(["rabbitmqctl", "version"]);
            BrokerVersion = version.Stdout.Trim();
        }
        catch (Exception ex)
        {
            SkipReason = "RabbitMQ container could not be started (is Docker running with a Linux engine?): "
                + ex.GetType().Name + ": " + ex.Message;
        }
    }

    public void SkipIfUnavailable()
    {
        if (SkipReason is not null)
        {
            Assert.Skip(SkipReason);
        }
    }

    /// <summary>Creates an empty virtual host with full permissions for the admin user.</summary>
    public async Task<string> CreateVirtualHostAsync()
    {
        SkipIfUnavailable();
        var vhost = "t-" + Guid.NewGuid().ToString("N")[..10];
        await ExecAsync($"rabbitmqctl add_vhost {vhost} && rabbitmqctl set_permissions -p {vhost} {AdminUser} '.*' '.*' '.*'");
        return vhost;
    }

    public Task CreateUserAsync(string vhost, string user, string password, string configure, string write, string read) =>
        ExecAsync($"rabbitmqctl add_user {user} {password} && rabbitmqctl set_permissions -p {vhost} {user} '{configure}' '{write}' '{read}'");

    public Task CloseConnectionsAsync(string vhost) => ExecAsync($"rabbitmqctl close_all_connections -p {vhost} 'integration test'");

    public async Task ExecAsync(string script)
    {
        var result = await Container.ExecAsync(["sh", "-c", script]);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException($"'{script}' failed with {result.ExitCode}: {result.Stderr}");
        }
    }

    public async Task<IConnection> ConnectAdminAsync(string vhost)
    {
        var factory = new ConnectionFactory
        {
            HostName = Host,
            Port = AmqpPort,
            VirtualHost = vhost,
            UserName = AdminUser,
            Password = AdminPassword,
            ClientProvidedName = "integration-test-admin",
        };
        return await factory.CreateConnectionAsync();
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }

        SqliteConnection.ClearAllPools();
        try
        {
            Directory.Delete(Root, recursive: true);
        }
        catch (IOException)
        {
            // Log files may still be held briefly by a finalizing sink; a stale temp folder is harmless.
        }
        catch (UnauthorizedAccessException)
        {
            // Same as above.
        }
    }
}
