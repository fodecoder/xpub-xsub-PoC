using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using OrderEvents.Contracts;

namespace OrderEvents.Messaging;

/// <summary>
/// Business logic of one consumer. Resolved from a new DI scope for every delivery.
/// </summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1711", Justification = "Name fixed by the shared contract in docs/PLAN.md section 3.5; not a .NET event delegate.")]
public interface IEventHandler
{
    /// <summary>
    /// Creates the handler's own tables (idempotent, e.g. CREATE TABLE IF NOT EXISTS). Called once
    /// at startup, inside a transaction, on the same database as the dedup table.
    /// </summary>
    Task EnsureSchemaAsync(SqliteConnection connection, SqliteTransaction transaction, CancellationToken cancellationToken);

    /// <summary>
    /// Applies the side effect of one event. All writes MUST use <see cref="EventContext.Connection"/>
    /// and <see cref="EventContext.Transaction"/> (or <see cref="EventContext.CreateCommand"/>): the
    /// dedup row is committed in the same transaction, and the message is acked only after commit.
    /// Throw <see cref="PermanentMessageException"/> for errors that retrying cannot fix.
    /// </summary>
    Task HandleAsync(EventContext context, CancellationToken cancellationToken);
}

/// <summary>What a handler gets for one delivery.</summary>
public sealed class EventContext
{
    internal EventContext(
        string consumerName,
        IncomingEvent incoming,
        SqliteConnection connection,
        SqliteTransaction transaction)
    {
        ConsumerName = consumerName;
        MessageId = incoming.MessageId;
        CorrelationId = incoming.CorrelationId;
        EventType = incoming.EventType;
        Event = incoming.Event;
        DeliveryCount = incoming.DeliveryCount;
        Timestamp = incoming.Timestamp;
        Connection = connection;
        Transaction = transaction;
    }

    public string ConsumerName { get; }

    public string MessageId { get; }

    public string? CorrelationId { get; }

    public string EventType { get; }

    public IOrderEvent Event { get; }

    /// <summary>RabbitMQ x-delivery-count: previous failed deliveries (0 on first delivery).</summary>
    public long DeliveryCount { get; }

    /// <summary>Publish time (AMQP timestamp, second precision), when present.</summary>
    public DateTimeOffset? Timestamp { get; }

    public SqliteConnection Connection { get; }

    public SqliteTransaction Transaction { get; }

    /// <summary>A command already bound to <see cref="Transaction"/>.</summary>
    public SqliteCommand CreateCommand(string commandText)
    {
        var command = Connection.CreateCommand();
        command.Transaction = Transaction;
        command.CommandText = commandText;
        return command;
    }
}

/// <summary>
/// The message can never be processed (invalid business data, unsupported state): it goes to the
/// DLQ immediately, without retries.
/// </summary>
public sealed class PermanentMessageException : Exception
{
    public PermanentMessageException()
    {
    }

    public PermanentMessageException(string message)
        : base(message)
    {
    }

    public PermanentMessageException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>Configuration section <c>Consumer</c>.</summary>
public sealed class ConsumerOptions
{
    public const string SectionName = "Consumer";

    public ushort PrefetchCount { get; set; } = 10;

    /// <summary>In-process handler attempts per delivery before rejecting it to the DLQ.</summary>
    public int MaxAttempts { get; set; } = 3;

    public TimeSpan InitialBackoff { get; set; } = TimeSpan.FromSeconds(1);

    public TimeSpan MaxBackoff { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Delay between attempts to (re)start consuming when topology or broker is unavailable.</summary>
    public TimeSpan RestartBackoff { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>How long a consumer whose channel or subscription dropped waits for the client's
    /// automatic recovery before rebuilding channel and subscription itself.</summary>
    public TimeSpan RecoveryGracePeriod { get; set; } = TimeSpan.FromSeconds(30);
}

internal sealed class ConsumerOptionsValidator : IValidateOptions<ConsumerOptions>
{
    public ValidateOptionsResult Validate(string? name, ConsumerOptions options) =>
        options.PrefetchCount < 1 || options.MaxAttempts < 1 || options.InitialBackoff < TimeSpan.Zero
            || options.MaxBackoff < options.InitialBackoff || options.RestartBackoff <= TimeSpan.Zero || options.RecoveryGracePeriod < TimeSpan.Zero
            ? ValidateOptionsResult.Fail("Consumer: PrefetchCount >= 1, MaxAttempts >= 1, 0 <= InitialBackoff <= MaxBackoff, RestartBackoff > 0, RecoveryGracePeriod >= 0.")
            : ValidateOptionsResult.Success;
}
