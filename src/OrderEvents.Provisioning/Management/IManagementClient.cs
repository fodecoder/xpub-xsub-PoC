using OrderEvents.Provisioning.Model;

namespace OrderEvents.Provisioning.Management;

internal sealed record OverviewInfo(string RabbitMqVersion, string ErlangVersion, string Node, string ClusterName);

internal sealed record WhoAmI(string Name, IReadOnlyList<string> Tags)
{
    public bool IsAdministrator => Tags.Contains("administrator", StringComparer.Ordinal);
}

internal sealed record ExchangeInfo(string Name, string Type, bool Durable, bool AutoDelete, bool Internal);

internal sealed record QueueInfo(
    string Name,
    string Type,
    bool Durable,
    bool AutoDelete,
    IReadOnlyDictionary<string, string> Arguments,
    long Messages,
    long MessagesReady,
    long MessagesUnacknowledged,
    int Consumers);

internal sealed record BindingInfo(string Source, string Destination, string DestinationType, string RoutingKey, string PropertiesKey);

internal sealed record UserInfo(string Name, IReadOnlyList<string> Tags, string PasswordHash, string HashingAlgorithm);

internal sealed record PermissionInfo(string User, Permission Permission);

internal sealed record NodeInfo(string Name, IReadOnlyList<string> ConfigFiles, string? DbDir, string? EnabledPluginFile, bool Running);

internal sealed record FeatureFlagInfo(string Name, string State, string Stability);

/// <summary>
/// The subset of the RabbitMQ Management HTTP API used by provisioning
/// (https://www.rabbitmq.com/docs/http-api-reference, accessed 2026-11-26). Behind an
/// interface so plan computation and idempotency are unit-testable without a broker.
/// GET methods return null/empty for 404. Errors are thrown as <see cref="ProvisioningException"/>
/// with the exit code already mapped (4 unreachable, 5 auth, 7 API error).
/// </summary>
internal interface IManagementClient
{
    Task<OverviewInfo> GetOverviewAsync(CancellationToken ct);

    Task<WhoAmI> WhoAmIAsync(CancellationToken ct);

    Task<bool> VhostExistsAsync(string vhost, CancellationToken ct);

    Task PutVhostAsync(string vhost, string description, CancellationToken ct);

    Task<IReadOnlyList<ExchangeInfo>> GetExchangesAsync(string vhost, CancellationToken ct);

    Task PutExchangeAsync(string vhost, ExchangeSpec exchange, CancellationToken ct);

    Task<IReadOnlyList<QueueInfo>> GetQueuesAsync(string vhost, CancellationToken ct);

    Task PutQueueAsync(string vhost, QueueSpec queue, CancellationToken ct);

    /// <summary>
    /// Unconditional delete (404 = already gone). The if-empty flag cannot be used: RabbitMQ 4.4.1
    /// answers 400 "not supported by quorum queues" (verified 2026-11-26), so callers re-check counts.
    /// </summary>
    Task DeleteQueueAsync(string vhost, string queue, CancellationToken ct);

    Task<IReadOnlyList<BindingInfo>> GetBindingsAsync(string vhost, CancellationToken ct);

    Task CreateBindingAsync(string vhost, BindingSpec binding, CancellationToken ct);

    Task DeleteBindingAsync(string vhost, string exchange, string queue, string propertiesKey, CancellationToken ct);

    Task<IReadOnlyList<UserInfo>> GetUsersAsync(CancellationToken ct);

    Task PutUserAsync(string user, string password, string tags, CancellationToken ct);

    Task DeleteUserAsync(string user, CancellationToken ct);

    Task<IReadOnlyList<PermissionInfo>> GetPermissionsAsync(string vhost, CancellationToken ct);

    Task PutPermissionsAsync(string vhost, string user, Permission permission, CancellationToken ct);

    Task<IReadOnlyList<NodeInfo>> GetNodesAsync(CancellationToken ct);

    Task<IReadOnlyList<FeatureFlagInfo>> GetFeatureFlagsAsync(CancellationToken ct);

    /// <summary>GET /api/health/checks/alarms: null when healthy, otherwise the reason text.</summary>
    Task<string?> GetAlarmsAsync(CancellationToken ct);

    /// <summary>GET /api/health/checks/port-listener/{port}: true/false, null when the check is not available.</summary>
    Task<bool?> IsPortListenerAsync(int port, CancellationToken ct);
}

/// <summary>Creates clients for a given credential (admin bootstrap switches credentials).</summary>
internal interface IManagementClientFactory
{
    Uri BaseAddress { get; }

    IManagementClient Create(string userName, string password);

    /// <summary>
    /// Unauthenticated probe: true when the endpoint answers like the RabbitMQ management plugin
    /// (any HTTP status from /api/overview with a RabbitMQ realm or JSON error body).
    /// </summary>
    Task<bool> ProbeAsync(CancellationToken ct);
}
