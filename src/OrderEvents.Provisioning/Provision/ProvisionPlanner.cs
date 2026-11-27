using OrderEvents.Contracts;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Security;

namespace OrderEvents.Provisioning.Provision;

internal enum CredentialStatus
{
    Missing,
    Matches,
    PasswordMismatch,
    ReadersDiffer,
    Unreadable,
}

/// <summary>An application broker user (publisher or consumer) and who may read its .cred file.</summary>
internal sealed record UserSpec(string Name, Permission Permission, IReadOnlyList<string> CredentialReaders, string? Consumer);

internal sealed record DesiredState(
    string VirtualHost,
    string AdminUser,
    IReadOnlyList<ExchangeSpec> Exchanges,
    IReadOnlyList<QueueSpec> Queues,
    IReadOnlyList<BindingSpec> Bindings,
    IReadOnlyList<UserSpec> Users,
    IReadOnlyList<string> ConsumersToRemove,
    bool Force,
    bool DisableGuest)
{
    public static DesiredState For(IReadOnlyList<string> consumers, IReadOnlyList<string> toRemove, AccountMode mode, string currentUser, bool force, bool disableGuest)
    {
        var users = new List<UserSpec>
        {
            new(Topology.PublisherUser, PermissionRules.Publisher(), Security.CredentialReaders.ForPublisher(mode, currentUser), null),
        };
        users.AddRange(consumers.Select(c => new UserSpec(Topology.UserFor(c), PermissionRules.Consumer(c), Security.CredentialReaders.ForConsumer(mode, c, currentUser), c)));

        return new DesiredState(
            Topology.VirtualHost,
            Topology.AdminUser,
            TopologyDefinition.Exchanges,
            // DLQ before main queue: from the moment the main queue exists, rejected messages need a target.
            consumers.SelectMany(c => new[] { TopologyDefinition.DeadLetterQueue(c), TopologyDefinition.MainQueue(c) }).ToList(),
            consumers.SelectMany(TopologyDefinition.Bindings).ToList(),
            users,
            toRemove,
            force,
            disableGuest);
    }
}

/// <summary>Current broker state as read through the management API plus the local .cred files.</summary>
internal sealed record BrokerSnapshot(
    bool VirtualHostExists,
    IReadOnlyList<ExchangeInfo> Exchanges,
    IReadOnlyList<QueueInfo> Queues,
    IReadOnlyList<BindingInfo> Bindings,
    IReadOnlyList<UserInfo> Users,
    IReadOnlyList<PermissionInfo> Permissions,
    IReadOnlyDictionary<string, CredentialStatus> Credentials)
{
    public static BrokerSnapshot Empty { get; } = new(false, [], [], [], [], [], new Dictionary<string, CredentialStatus>());

    public QueueInfo? Queue(string name) => Queues.FirstOrDefault(q => q.Name == name);

    public UserInfo? User(string name) => Users.FirstOrDefault(u => u.Name == name);

    public Permission? PermissionOf(string user) => Permissions.FirstOrDefault(p => p.User == user)?.Permission;

    public CredentialStatus CredentialOf(string user) =>
        Credentials.TryGetValue(user, out var s) ? s : CredentialStatus.Missing;

    public IEnumerable<BindingInfo> BindingsBetween(string exchange, string queue) =>
        Bindings.Where(b => b.Source == exchange && b.Destination == queue && b.DestinationType == "queue");
}

internal abstract record ProvisionAction(string Description);

internal sealed record CreateVhost(string VirtualHost) : ProvisionAction($"create virtual host '{VirtualHost}'");

internal sealed record DeclareExchange(ExchangeSpec Exchange) : ProvisionAction($"declare {Exchange.Type} exchange '{Exchange.Name}'");

internal sealed record DeclareQueue(QueueSpec Queue) : ProvisionAction($"declare quorum queue '{Queue.Name}'");

internal sealed record CreateBinding(BindingSpec Binding) : ProvisionAction($"bind '{Binding.Exchange}' -> '{Binding.Queue}' (routing key '{Binding.RoutingKey}')");

internal enum PasswordReason
{
    NewUser,
    CredentialMissing,
    CredentialOutOfSync,
}

/// <summary>Generate a password, set it on the broker and (re)write the .cred file.</summary>
internal sealed record SetUserPassword(UserSpec User, PasswordReason Reason)
    : ProvisionAction(Reason == PasswordReason.NewUser ? $"create user '{User.Name}'" : $"reset password of user '{User.Name}' ({Reason})");

/// <summary>Rewrite the .cred file with the same password but different readers (account mode changed).</summary>
internal sealed record RewriteCredentialAcl(UserSpec User) : ProvisionAction($"update readers of credential file of '{User.Name}'");

internal sealed record ClearUserTags(UserSpec User) : ProvisionAction($"remove management tags from user '{User.Name}'");

internal sealed record SetPermissions(string User, Permission Permission) : ProvisionAction($"set permissions of '{User}'");

internal sealed record DeleteBinding(string Consumer, BindingInfo Binding) : ProvisionAction($"unbind '{Binding.Source}' -> '{Binding.Destination}'");

internal sealed record DeleteQueue(string Consumer, string Queue, long Messages, bool Force)
    : ProvisionAction($"delete queue '{Queue}'");

internal sealed record DeleteUser(string Consumer, string User) : ProvisionAction($"delete user '{User}'");

internal sealed record DeleteCredential(string Consumer, string User) : ProvisionAction($"delete credential file of '{User}'");

internal sealed record DeleteGuest() : ProvisionAction("delete the default 'guest' user");

internal sealed record ProvisionPlan(
    IReadOnlyList<ProvisionAction> Actions,
    IReadOnlyList<string> Unchanged,
    IReadOnlyList<string> Conflicts,
    IReadOnlyList<string> Retained);

/// <summary>
/// Pure function: desired state + current state => ordered actions. No I/O, so idempotency
/// (second run => no actions) is proven by unit tests.
/// </summary>
internal static class ProvisionPlanner
{
    public static ProvisionPlan Plan(DesiredState desired, BrokerSnapshot current)
    {
        var actions = new List<ProvisionAction>();
        var unchanged = new List<string>();
        var conflicts = new List<string>();
        var retained = new List<string>();

        if (current.VirtualHostExists)
        {
            unchanged.Add($"virtual host '{desired.VirtualHost}'");
        }
        else
        {
            actions.Add(new CreateVhost(desired.VirtualHost));
        }

        PlanPermission(desired.AdminUser, PermissionRules.Admin(), current, actions, unchanged);

        foreach (var exchange in desired.Exchanges)
        {
            var existing = current.Exchanges.FirstOrDefault(e => e.Name == exchange.Name);
            if (existing is null)
            {
                actions.Add(new DeclareExchange(exchange));
            }
            else if (existing.Type != exchange.Type || existing.Durable != exchange.Durable || existing.AutoDelete != exchange.AutoDelete || existing.Internal != exchange.Internal)
            {
                conflicts.Add($"Exchange '{exchange.Name}' exists as type={existing.Type} durable={existing.Durable} auto_delete={existing.AutoDelete}; expected type={exchange.Type} durable=True auto_delete=False. Exchanges cannot be changed in place: delete it in the dashboard (no messages are stored in exchanges) and re-run.");
            }
            else
            {
                unchanged.Add($"exchange '{exchange.Name}'");
            }
        }

        foreach (var queue in desired.Queues)
        {
            var existing = current.Queue(queue.Name);
            if (existing is null)
            {
                actions.Add(new DeclareQueue(queue));
                continue;
            }

            var differences = QueueDifferences(queue, existing);
            if (differences.Count > 0)
            {
                conflicts.Add($"Queue '{queue.Name}' exists with different settings ({string.Join("; ", differences)}). Queue arguments cannot be changed in place and deleting the queue would lose its {existing.Messages} messages: migrate it manually (see runbook) and re-run.");
            }
            else
            {
                unchanged.Add($"queue '{queue.Name}'");
            }
        }

        foreach (var binding in desired.Bindings)
        {
            if (current.BindingsBetween(binding.Exchange, binding.Queue).Any(b => b.RoutingKey == binding.RoutingKey))
            {
                unchanged.Add($"binding '{binding.Exchange}' -> '{binding.Queue}'");
            }
            else
            {
                actions.Add(new CreateBinding(binding));
            }
        }

        foreach (var user in desired.Users)
        {
            PlanUser(user, current, actions, unchanged);
            PlanPermission(user.Name, user.Permission, current, actions, unchanged);
        }

        foreach (var consumer in desired.ConsumersToRemove)
        {
            PlanRemoval(consumer, desired.Force, current, actions, retained);
        }

        if (desired.DisableGuest && current.User("guest") is not null)
        {
            actions.Add(new DeleteGuest());
        }

        return new ProvisionPlan(actions, unchanged, conflicts, retained);
    }

    private static List<string> QueueDifferences(QueueSpec desired, QueueInfo existing)
    {
        var differences = new List<string>();
        if (!existing.Durable)
        {
            differences.Add("durable=false");
        }

        if (existing.Type is { Length: > 0 } type && type != "quorum")
        {
            differences.Add($"type={type}");
        }

        foreach (var (key, value) in desired.CanonicalArguments)
        {
            if (!existing.Arguments.TryGetValue(key, out var actual))
            {
                differences.Add($"{key} missing");
            }
            else if (actual != value)
            {
                differences.Add($"{key}={actual} (expected {value})");
            }
        }

        return differences;
    }

    private static void PlanUser(UserSpec user, BrokerSnapshot current, List<ProvisionAction> actions, List<string> unchanged)
    {
        var existing = current.User(user.Name);
        if (existing is null)
        {
            actions.Add(new SetUserPassword(user, PasswordReason.NewUser));
            return;
        }

        switch (current.CredentialOf(user.Name))
        {
            case CredentialStatus.Missing:
            case CredentialStatus.Unreadable:
                actions.Add(new SetUserPassword(user, PasswordReason.CredentialMissing));
                break;
            case CredentialStatus.PasswordMismatch:
                actions.Add(new SetUserPassword(user, PasswordReason.CredentialOutOfSync));
                break;
            case CredentialStatus.ReadersDiffer:
                actions.Add(new RewriteCredentialAcl(user));
                break;
            default:
                // Matching password and ACL: never rotate on re-run (services keep working).
                if (existing.Tags.Count > 0)
                {
                    actions.Add(new ClearUserTags(user));
                }
                else
                {
                    unchanged.Add($"user '{user.Name}'");
                }

                break;
        }
    }

    private static void PlanPermission(string user, Permission desired, BrokerSnapshot current, List<ProvisionAction> actions, List<string> unchanged)
    {
        if (current.PermissionOf(user) == desired)
        {
            unchanged.Add($"permissions of '{user}'");
        }
        else
        {
            actions.Add(new SetPermissions(user, desired));
        }
    }

    /// <summary>
    /// Zero-loss removal: unbind first (no new events reach the queue), then delete queues only
    /// when empty and without consumers (no consumer = nothing can be dead-lettered into the DLQ)
    /// unless --force; the executor re-reads the counts right before each delete. The user and its credential
    /// are removed only when both queues are gone, so the consumer can be re-installed to drain.
    /// </summary>
    private static void PlanRemoval(string consumer, bool force, BrokerSnapshot current, List<ProvisionAction> actions, List<string> retained)
    {
        var queueName = Topology.QueueFor(consumer);
        var dlqName = Topology.DeadLetterQueueFor(consumer);

        foreach (var binding in current.BindingsBetween(Topology.Exchange, queueName))
        {
            actions.Add(new DeleteBinding(consumer, binding));
        }

        var allGone = true;
        foreach (var name in new[] { queueName, dlqName })
        {
            var queue = current.Queue(name);
            if (queue is null)
            {
                continue;
            }

            // Statistics may be stale: this only pre-filters; the executor re-checks over AMQP.
            if (allGone && ((queue.Messages == 0 && queue.Consumers == 0) || force))
            {
                actions.Add(new DeleteQueue(consumer, name, queue.Messages, force));
            }
            else if (allGone)
            {
                allGone = false;
                retained.Add(queue.Messages == 0
                    ? $"Queue '{name}' of deselected consumer '{consumer}' still has {queue.Consumers} connected consumer(s): kept. Stop/uninstall the service first, then re-run."
                    : $"Queue '{name}' of deselected consumer '{consumer}' still holds {queue.Messages} messages ({queue.MessagesReady} ready, {queue.MessagesUnacknowledged} unacked): kept. Re-install the consumer to drain it, or re-run with --remove-unselected --force to delete the messages.");
            }
        }

        if (!allGone)
        {
            return;
        }

        var user = Topology.UserFor(consumer);
        if (current.User(user) is not null)
        {
            actions.Add(new DeleteUser(consumer, user));
        }

        if (current.CredentialOf(user) != CredentialStatus.Missing)
        {
            actions.Add(new DeleteCredential(consumer, user));
        }
    }
}
