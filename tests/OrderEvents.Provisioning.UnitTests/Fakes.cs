using System.Runtime.Versioning;
using OrderEvents.Messaging.Security;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Preflight;
using OrderEvents.Provisioning.Provision;
using OrderEvents.Provisioning.Security;

[assembly: SupportedOSPlatform("windows")]

namespace OrderEvents.Provisioning.UnitTests;

/// <summary>In-memory broker that honours the PUT/POST/DELETE semantics the planner relies on.</summary>
internal sealed class FakeManagementClient : IManagementClient
{
    public HashSet<string> Vhosts { get; } = [];
    public Dictionary<string, ExchangeInfo> Exchanges { get; } = [];
    public Dictionary<string, QueueInfo> Queues { get; } = [];
    public List<BindingInfo> Bindings { get; } = [];
    public Dictionary<string, UserInfo> Users { get; } = [];
    public Dictionary<string, string> Passwords { get; } = [];
    public Dictionary<string, Permission> Permissions { get; } = [];
    public int Writes { get; private set; }

    public Task<OverviewInfo> GetOverviewAsync(CancellationToken ct) => Task.FromResult(new OverviewInfo("4.4.1", "29.1.3", "rabbit@test", "test"));

    public Task<WhoAmI> WhoAmIAsync(CancellationToken ct) => Task.FromResult(new WhoAmI("orderevents-admin", ["administrator"]));

    public Task<bool> VhostExistsAsync(string vhost, CancellationToken ct) => Task.FromResult(Vhosts.Contains(vhost));

    public Task PutVhostAsync(string vhost, string description, CancellationToken ct) => Write(() => Vhosts.Add(vhost));

    public Task<IReadOnlyList<ExchangeInfo>> GetExchangesAsync(string vhost, CancellationToken ct) => Task.FromResult<IReadOnlyList<ExchangeInfo>>(Exchanges.Values.ToList());

    public Task PutExchangeAsync(string vhost, ExchangeSpec exchange, CancellationToken ct) =>
        Write(() => Exchanges[exchange.Name] = new ExchangeInfo(exchange.Name, exchange.Type, exchange.Durable, exchange.AutoDelete, exchange.Internal));

    public Task<IReadOnlyList<QueueInfo>> GetQueuesAsync(string vhost, CancellationToken ct) => Task.FromResult<IReadOnlyList<QueueInfo>>(Queues.Values.ToList());

    public Task PutQueueAsync(string vhost, QueueSpec queue, CancellationToken ct) =>
        Write(() => Queues[queue.Name] = new QueueInfo(queue.Name, "quorum", true, false, queue.CanonicalArguments, 0, 0, 0, 0));

    public Task DeleteQueueAsync(string vhost, string queue, CancellationToken ct) => Write(() =>
    {
        Queues.Remove(queue);
        Bindings.RemoveAll(b => b.Destination == queue);
    });

    public Task<IReadOnlyList<BindingInfo>> GetBindingsAsync(string vhost, CancellationToken ct) => Task.FromResult<IReadOnlyList<BindingInfo>>(Bindings.ToList());

    public Task CreateBindingAsync(string vhost, BindingSpec binding, CancellationToken ct) =>
        Write(() => Bindings.Add(new BindingInfo(binding.Exchange, binding.Queue, "queue", binding.RoutingKey, binding.RoutingKey.Length == 0 ? "~" : binding.RoutingKey)));

    public Task DeleteBindingAsync(string vhost, string exchange, string queue, string propertiesKey, CancellationToken ct) =>
        Write(() => Bindings.RemoveAll(b => b.Source == exchange && b.Destination == queue && b.PropertiesKey == propertiesKey));

    public Task<IReadOnlyList<UserInfo>> GetUsersAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<UserInfo>>(Users.Values.ToList());

    public Task PutUserAsync(string user, string password, string tags, CancellationToken ct) => Write(() =>
    {
        Users[user] = new UserInfo(user, tags.Split(',', StringSplitOptions.RemoveEmptyEntries), string.Empty, "rabbit_password_hashing_sha256");
        Passwords[user] = password;
    });

    public Task DeleteUserAsync(string user, CancellationToken ct) => Write(() =>
    {
        Users.Remove(user);
        Permissions.Remove(user);
    });

    public Task<IReadOnlyList<PermissionInfo>> GetPermissionsAsync(string vhost, CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<PermissionInfo>>(Permissions.Select(p => new PermissionInfo(p.Key, p.Value)).ToList());

    public Task PutPermissionsAsync(string vhost, string user, Permission permission, CancellationToken ct) => Write(() => Permissions[user] = permission);

    public Task<IReadOnlyList<NodeInfo>> GetNodesAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<NodeInfo>>([]);

    public Task<IReadOnlyList<FeatureFlagInfo>> GetFeatureFlagsAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<FeatureFlagInfo>>([]);

    public Task<string?> GetAlarmsAsync(CancellationToken ct) => Task.FromResult<string?>(null);

    public Task<bool?> IsPortListenerAsync(int port, CancellationToken ct) => Task.FromResult<bool?>(true);

    public void SetMessages(string queue, long messages, int consumers = 0) =>
        Queues[queue] = Queues[queue] with { Messages = messages, MessagesReady = messages, Consumers = consumers };

    private Task Write(Action change)
    {
        change();
        Writes++;
        return Task.CompletedTask;
    }
}

internal sealed class FakeSecretStore : ISecretStore
{
    public Dictionary<string, (BrokerCredential Credential, IReadOnlyList<string> Readers)> Files { get; } = [];

    public bool Exists(string user) => Files.ContainsKey(user);

    public BrokerCredential Read(string user) => Files[user].Credential;

    public void Write(BrokerCredential credential, IReadOnlyList<string> readers) => Files[credential.UserName] = (credential, readers.ToList());

    public bool HasExactReaders(string user, IReadOnlyList<string> readers) => Files[user].Readers.SequenceEqual(readers);

    public void Delete(string user) => Files.Remove(user);

    public HashSet<string> MissingAccounts { get; } = new(StringComparer.OrdinalIgnoreCase);

    public bool AccountExists(string account) => !MissingAccounts.Contains(account);
}

internal sealed class SequencePasswords : IPasswordGenerator
{
    private int _next;

    public string Generate() => "generated-password-" + Interlocked.Increment(ref _next);
}

/// <summary>Credential check against the fake broker's passwords; queue counts are authoritative per test.</summary>
internal sealed class FakeAmqp(FakeManagementClient broker) : IAmqpChecks
{
    public Dictionary<string, QueueCounts> Counts { get; } = [];

    public Task<CredentialCheck> CheckCredentialAsync(string user, string password, CancellationToken ct) =>
        Task.FromResult(broker.Passwords.TryGetValue(user, out var p) && p == password ? CredentialCheck.Valid : CredentialCheck.Rejected);

    public Task<QueueCounts?> InspectQueueAsync(BrokerCredential admin, string queue, CancellationToken ct) =>
        Task.FromResult(broker.Queues.ContainsKey(queue)
            ? Counts.TryGetValue(queue, out var c) ? c : new QueueCounts(0, 0)
            : null);
}

internal sealed class FakePortProbe : IPortProbe
{
    public Dictionary<int, (string Name, bool IsRabbit)> Listeners { get; } = [];

    public bool IsInUse(int port) => Listeners.ContainsKey(port);

    public (string Name, int Pid)? Owner(int port) => Listeners.TryGetValue(port, out var l) ? (l.Name, 1234) : null;

    public Task<bool> IsRabbitMqAmqpAsync(int port, CancellationToken ct) => Task.FromResult(Listeners.TryGetValue(port, out var l) && l.IsRabbit);

    public Task<bool> IsRabbitMqManagementAsync(int port, CancellationToken ct) => Task.FromResult(Listeners.TryGetValue(port, out var l) && l.IsRabbit);
}
