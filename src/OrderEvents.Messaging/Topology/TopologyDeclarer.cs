using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Names = OrderEvents.Contracts.Topology;

namespace OrderEvents.Messaging;

/// <summary>Thrown when a broker object that this process must not create does not exist.</summary>
public sealed class TopologyMissingException : Exception
{
    public TopologyMissingException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }

    public TopologyMissingException()
    {
    }

    public TopologyMissingException(string message)
        : base(message)
    {
    }
}

/// <summary>
/// Idempotent declarations of the OrderEvents topology. All declarations use
/// <see cref="TopologyArguments"/>, so repeated calls (and calls from different components) never
/// conflict. Who declares what, and the permissions it needs, is decided in docs/adr/0002.
/// </summary>
public static class TopologyDeclarer
{
    /// <summary>Full topology: exchanges, then queues, DLQs and bindings of every consumer. Needs
    /// configure/write/read on all objects (provisioning admin user, tests).</summary>
    public static async Task DeclareAllAsync(IChannel channel, IEnumerable<string> consumers, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(consumers);
        await DeclareExchangesAsync(channel, cancellationToken).ConfigureAwait(false);
        foreach (var consumer in consumers)
        {
            await DeclareConsumerQueuesAsync(channel, consumer, cancellationToken).ConfigureAwait(false);
        }
    }

    public static async Task DeclareExchangesAsync(IChannel channel, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(channel);
        await channel.ExchangeDeclareAsync(
            Names.Exchange, TopologyArguments.ExchangeType, durable: true, autoDelete: false,
            arguments: null, cancellationToken: cancellationToken).ConfigureAwait(false);
        await channel.ExchangeDeclareAsync(
            Names.DeadLetterExchange, TopologyArguments.DeadLetterExchangeType, durable: true, autoDelete: false,
            arguments: null, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Queue, DLQ and both bindings of one consumer. The exchanges must already exist.
    /// Permissions: configure on both queues, write on both queues and on the DLX, read on both
    /// queues and on both exchanges (see docs/adr/0002 for the exact regular expressions).
    /// </summary>
    public static async Task DeclareConsumerQueuesAsync(IChannel channel, string consumer, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(channel);
        var queue = Names.QueueFor(consumer);
        var deadLetterQueue = Names.DeadLetterQueueFor(consumer);

        // DLQ first: from the moment the main queue exists, rejected messages need a target.
        await channel.QueueDeclareAsync(
            deadLetterQueue, durable: true, exclusive: false, autoDelete: false,
            arguments: TopologyArguments.ForDeadLetterQueue(consumer), cancellationToken: cancellationToken).ConfigureAwait(false);
        await channel.QueueBindAsync(
            deadLetterQueue, Names.DeadLetterExchange, TopologyArguments.DeadLetterRoutingKeyFor(consumer),
            arguments: null, cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.QueueDeclareAsync(
            queue, durable: true, exclusive: false, autoDelete: false,
            arguments: TopologyArguments.ForQueue(consumer), cancellationToken: cancellationToken).ConfigureAwait(false);
        await channel.QueueBindAsync(
            queue, Names.Exchange, TopologyArguments.FanoutRoutingKey,
            arguments: null, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Passive check of both exchanges. Uses a throw-away channel because a failed passive
    /// declaration closes the channel (404 NOT_FOUND).
    /// </summary>
    /// <exception cref="TopologyMissingException">An exchange does not exist (provisioning not run).</exception>
    public static Task VerifyExchangesAsync(IConnection connection, CancellationToken cancellationToken) =>
        VerifyExchangesAsync(connection, [Names.Exchange, Names.DeadLetterExchange], cancellationToken);

    public static async Task VerifyExchangesAsync(IConnection connection, IReadOnlyList<string> exchanges, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(exchanges);
        foreach (var exchange in exchanges)
        {
            var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            await using (channel.ConfigureAwait(false))
            {
                try
                {
                    await channel.ExchangeDeclarePassiveAsync(exchange, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.NotFound)
                {
                    throw new TopologyMissingException(
                        $"Exchange '{exchange}' does not exist in this virtual host. Run 'OrderEvents.Provisioning provision'.", ex);
                }
            }
        }
    }
}
