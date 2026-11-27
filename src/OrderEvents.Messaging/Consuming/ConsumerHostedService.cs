using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Names = OrderEvents.Contracts.Topology;

namespace OrderEvents.Messaging;

/// <summary>
/// Consumes <c>orderevents.&lt;consumer&gt;</c> with manual acks. Per delivery: classify (poison to
/// DLQ), then dedup + handler + dedup row in one SQLite transaction, commit, and only then ack.
/// Handler failures are retried in process with backoff; after MaxAttempts, or on
/// <see cref="PermanentMessageException"/>, the delivery is rejected without requeue (to the DLQ).
/// It never requeues in a loop. Deliveries are processed one at a time (dispatch concurrency 1),
/// which keeps per-queue ordering and makes the in-flight tracking a single semaphore.
/// </summary>
internal sealed class ConsumerHostedService : BackgroundService
{
    private readonly string _consumerName;
    private readonly string _queue;
    private readonly Type _handlerType;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly RabbitConnectionProvider _connections;
    private readonly ConsumerOptions _options;
    private readonly OrderEventsServiceInfo _serviceInfo;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ConsumerHostedService> _logger;
    private readonly SqliteConsumerStore _store;

    private readonly SemaphoreSlim _inFlight = new(1, 1);
    private readonly SemaphoreSlim _channelGate = new(1, 1);

    // Cancelled when stop begins: aborts retry backoff waits, never a running handler.
    private readonly CancellationTokenSource _stopRequested = new();

    // Cancelled only when the host shutdown timeout expires: aborts the running handler, whose
    // transaction then rolls back and whose message is redelivered later.
    private readonly CancellationTokenSource _handlerAbort = new();

    private volatile bool _stopping;
    private TaskCompletionSource _lostSignal = NewSignal();
    private IChannel? _channel;
    private string? _consumerTag;

    public ConsumerHostedService(
        string consumerName,
        Type handlerType,
        IServiceScopeFactory scopeFactory,
        RabbitConnectionProvider connections,
        IOptions<ConsumerOptions> options,
        OrderEventsServiceInfo serviceInfo,
        TimeProvider timeProvider,
        ILogger<ConsumerHostedService> logger)
    {
        _consumerName = consumerName;
        _queue = Names.QueueFor(consumerName);
        _handlerType = handlerType;
        _scopeFactory = scopeFactory;
        _connections = connections;
        _options = options.Value;
        _serviceInfo = serviceInfo;
        _timeProvider = timeProvider;
        _logger = logger;
        _store = new SqliteConsumerStore(SqliteConsumerStore.PathFor(serviceInfo.ServiceName, consumerName));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await InitializeStoreAsync(stoppingToken).ConfigureAwait(false);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var consumer = await StartConsumingAsync(stoppingToken).ConfigureAwait(false);
                await WaitUntilLostAsync(consumer, stoppingToken).ConfigureAwait(false);
                _logger.LogWarning("Consumer on {Queue} lost its channel or subscription and did not recover; restarting", _queue);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Cannot consume from {Queue}; retrying in {Delay}", _queue, _options.RestartBackoff);
            }

            await CloseChannelAsync().ConfigureAwait(false);
            try
            {
                await Task.Delay(_options.RestartBackoff, _timeProvider, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task InitializeStoreAsync(CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var handler = (IEventHandler)scope.ServiceProvider.GetRequiredService(_handlerType);
        await _store.InitializeAsync(handler, cancellationToken).ConfigureAwait(false);
        _logger.LogInformation("Idempotency store for {Consumer} ready at {DatabasePath}", _consumerName, _store.DatabasePath);
    }

    /// <summary>
    /// Returns when the subscription is gone for good. A connection failure also raises the
    /// shutdown/unregistered events, but automatic recovery then restores channel and consumer; so
    /// after a signal the consumer gets a grace period to recover before it is rebuilt from scratch.
    /// </summary>
    private async Task WaitUntilLostAsync(AsyncEventingBasicConsumer consumer, CancellationToken cancellationToken)
    {
        while (true)
        {
            await _lostSignal.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            _lostSignal = NewSignal();
            var deadline = _timeProvider.GetUtcNow() + _options.RecoveryGracePeriod;
            while (_timeProvider.GetUtcNow() < deadline && !(_channel is { IsOpen: true } && consumer.IsRunning))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(500), _timeProvider, cancellationToken).ConfigureAwait(false);
            }

            if (!(_channel is { IsOpen: true } && consumer.IsRunning))
            {
                return;
            }

            _logger.LogInformation("Consumer on {Queue} recovered with its connection", _queue);
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task<AsyncEventingBasicConsumer> StartConsumingAsync(CancellationToken cancellationToken)
    {
        _lostSignal = NewSignal();
        var connection = await _connections.GetConnectionAsync(cancellationToken).ConfigureAwait(false);

        // Exchanges belong to provisioning: the consumer user may only check them (ADR 0002).
        await TopologyDeclarer.VerifyExchangesAsync(connection, cancellationToken).ConfigureAwait(false);

        await _channelGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            _channel = channel;

            // Same arguments as provisioning, so this is a no-op on a provisioned broker and recreates
            // the queue otherwise. The client records it and replays it on topology recovery.
            await TopologyDeclarer.DeclareConsumerQueuesAsync(channel, _consumerName, cancellationToken).ConfigureAwait(false);
            await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: _options.PrefetchCount, global: false, cancellationToken).ConfigureAwait(false);

            channel.ChannelShutdownAsync += (_, args) =>
            {
                if (!_stopping && args.Initiator != ShutdownInitiator.Application)
                {
                    // Either a connection failure (automatic recovery restores the channel) or a
                    // channel-level error such as 406 (the channel stays closed): WaitUntilLostAsync tells them apart.
                    _logger.LogWarning("Channel of {Queue} closed by {Initiator}: {ReplyCode} {ReplyText}", _queue, args.Initiator, args.ReplyCode, args.ReplyText);
                    _lostSignal.TrySetResult();
                }

                return Task.CompletedTask;
            };

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += (_, delivery) => OnReceivedAsync(channel, delivery);
            consumer.UnregisteredAsync += (_, _) =>
            {
                // Also raised by the broker cancelling the subscription (e.g. queue deleted).
                if (!_stopping)
                {
                    _lostSignal.TrySetResult();
                }

                return Task.CompletedTask;
            };

            _consumerTag = await channel.BasicConsumeAsync(_queue, autoAck: false, consumer, cancellationToken).ConfigureAwait(false);
            _logger.LogInformation(
                "Consuming {Queue} as {UserName} with prefetch {PrefetchCount}, max attempts {MaxAttempts}",
                _queue, _connections.UserName, _options.PrefetchCount, _options.MaxAttempts);
            return consumer;
        }
        finally
        {
            _channelGate.Release();
        }
    }

    private async Task OnReceivedAsync(IChannel channel, BasicDeliverEventArgs delivery)
    {
        if (_stopping)
        {
            // Prefetched but not started: hand it back once. basic.nack does not increment the quorum
            // queue delivery-count, so shutdowns do not push healthy messages towards the limit.
            await SafeAckOperationAsync(() => channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: true), delivery.DeliveryTag, "return").ConfigureAwait(false);
            return;
        }

        await _inFlight.WaitAsync().ConfigureAwait(false);
        try
        {
            await HandleDeliveryAsync(channel, delivery).ConfigureAwait(false);
        }
        finally
        {
            _inFlight.Release();
        }
    }

    private async Task HandleDeliveryAsync(IChannel channel, BasicDeliverEventArgs delivery)
    {
        var properties = delivery.BasicProperties;
        var tag = delivery.DeliveryTag;
        var deliveryCount = DeliveryClassifier.DeliveryCount(properties.Headers);

        using var logScope = _logger.BeginScope(new Dictionary<string, object?>
        {
            ["Service"] = _serviceInfo.ServiceName,
            ["MessageId"] = properties.MessageId,
            ["CorrelationId"] = properties.CorrelationId,
            ["Queue"] = _queue,
            ["DeliveryTag"] = tag,
            ["RetryCount"] = deliveryCount,
        });

        var classification = DeliveryClassifier.Classify(
            properties.MessageId,
            properties.CorrelationId,
            properties.Type,
            delivery.Body.Span,
            properties.Headers,
            properties.IsTimestampPresent() ? properties.Timestamp.UnixTime : null);

        if (classification.Event is not { } incoming)
        {
            _logger.LogError(
                "Poison message {MessageId} of type {EventType} rejected to {DeadLetterQueue}: {Reason}",
                properties.MessageId, properties.Type, Names.DeadLetterQueueFor(_consumerName), classification.PoisonReason);
            await RejectAsync(channel, tag).ConfigureAwait(false);
            return;
        }

        for (var attempt = 1; ; attempt++)
        {
            // RetryCount (outer scope) is the broker's x-delivery-count: earlier failed deliveries of
            // this message. Attempt is the in-process try within this delivery (1..MaxAttempts).
            using var attemptScope = _logger.BeginScope(new Dictionary<string, object?> { ["Attempt"] = attempt });
            try
            {
                var outcome = await ProcessAsync(incoming).ConfigureAwait(false);
                if (outcome == ProcessingOutcome.Duplicate)
                {
                    _logger.LogInformation("Duplicate {MessageId} skipped: already processed", incoming.MessageId);
                }
                else
                {
                    _logger.LogInformation(
                        "Processed {EventType} {MessageId} for order {OrderId} at attempt {Attempt}",
                        incoming.EventType, incoming.MessageId, incoming.Event.OrderId, attempt);
                }

                await SafeAckOperationAsync(() => channel.BasicAckAsync(tag, multiple: false), tag, "ack").ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (_handlerAbort.IsCancellationRequested)
            {
                _logger.LogWarning("Shutdown timeout interrupted {MessageId}; rolled back, it will be redelivered", incoming.MessageId);
                return;
            }
            catch (PermanentMessageException ex)
            {
                _logger.LogError(ex, "Permanent failure processing {MessageId}; rejecting to {DeadLetterQueue}", incoming.MessageId, Names.DeadLetterQueueFor(_consumerName));
                await RejectAsync(channel, tag).ConfigureAwait(false);
                return;
            }
            catch (Exception ex)
            {
                if (!RetryPolicy.ShouldRetry(attempt, _options.MaxAttempts))
                {
                    _logger.LogError(
                        ex,
                        "Processing {MessageId} failed {Attempt}/{MaxAttempts} times; rejecting to {DeadLetterQueue}",
                        incoming.MessageId, attempt, _options.MaxAttempts, Names.DeadLetterQueueFor(_consumerName));
                    await RejectAsync(channel, tag).ConfigureAwait(false);
                    return;
                }

                var delay = RetryPolicy.Backoff(attempt, _options.InitialBackoff, _options.MaxBackoff);
                _logger.LogWarning(
                    ex,
                    "Processing {MessageId} failed at attempt {Attempt}/{MaxAttempts}; retrying in {Delay}",
                    incoming.MessageId, attempt, _options.MaxAttempts, delay);
                try
                {
                    await Task.Delay(delay, _timeProvider, _stopRequested.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    _logger.LogWarning("Stopping during retry backoff of {MessageId}; returning it to the queue", incoming.MessageId);
                    await SafeAckOperationAsync(() => channel.BasicNackAsync(tag, multiple: false, requeue: true), tag, "return").ConfigureAwait(false);
                    return;
                }
            }
        }
    }

    private async Task<ProcessingOutcome> ProcessAsync(IncomingEvent incoming)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var handler = (IEventHandler)scope.ServiceProvider.GetRequiredService(_handlerType);
        return await _store.ProcessAsync(_consumerName, incoming, handler.HandleAsync, _timeProvider, _handlerAbort.Token).ConfigureAwait(false);
    }

    private Task RejectAsync(IChannel channel, ulong tag) =>
        SafeAckOperationAsync(() => channel.BasicNackAsync(tag, multiple: false, requeue: false), tag, "reject");

    private async Task SafeAckOperationAsync(Func<ValueTask> operation, ulong tag, string kind)
    {
        try
        {
            await operation().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The broker requeues unacked messages when the channel closes; the dedup store makes
            // the redelivery harmless if the side effect was already committed.
            _logger.LogWarning(ex, "Could not {AckKind} delivery {DeliveryTag}: the message will be redelivered", kind, tag);
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _stopping = true;
        await _stopRequested.CancelAsync().ConfigureAwait(false);

        // Also while the connection is recovering: the auto-recovering channel deletes its record of
        // the consumer before sending basic.cancel, so recovery cannot resurrect it after stop.
        if (_channel is { } channel && _consumerTag is { } consumerTag)
        {
            try
            {
                await channel.BasicCancelAsync(consumerTag, noWait: false, cancellationToken).ConfigureAwait(false);
                _consumerTag = null;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Could not cancel the subscription on {Queue}", _queue);
            }
        }

        try
        {
            await _inFlight.WaitAsync(cancellationToken).ConfigureAwait(false);
            _inFlight.Release();
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning("Shutdown timeout reached while a message of {Queue} was in flight; aborting it", _queue);
            await _handlerAbort.CancelAsync().ConfigureAwait(false);
            if (await _inFlight.WaitAsync(TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false))
            {
                _inFlight.Release();
            }
        }

        await base.StopAsync(cancellationToken).ConfigureAwait(false);
        await CloseChannelAsync().ConfigureAwait(false);
        _logger.LogInformation("Consumer on {Queue} stopped", _queue);
    }

    /// <summary>
    /// Discards the current channel so that automatic recovery can never bring it (or its consumer)
    /// back, even when the connection is down or recovering. In RabbitMQ.Client 7.x the
    /// auto-recovering channel's DisposeAsync skips deregistration while the connection is not open,
    /// whereas BasicCancelAsync deletes the recorded consumer first and CloseAsync deregisters the
    /// channel in a finally block even when the close itself fails; so both are called
    /// unconditionally, each failure swallowed, before disposing.
    /// </summary>
    private async Task CloseChannelAsync()
    {
        await _channelGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_channel is not { } channel)
            {
                return;
            }

            _channel = null;
            var consumerTag = _consumerTag;
            _consumerTag = null;
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            if (consumerTag is not null)
            {
                try
                {
                    await channel.BasicCancelAsync(consumerTag, noWait: true, timeout.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogDebug(ex, "Ignoring error while cancelling the old subscription on {Queue}", _queue);
                }
            }

            try
            {
                await channel.CloseAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Ignoring error while closing the channel of {Queue}", _queue);
            }

            try
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Ignoring error while disposing the channel of {Queue}", _queue);
            }
        }
        finally
        {
            _channelGate.Release();
        }
    }
    public override void Dispose()
    {
        base.Dispose();
        _inFlight.Dispose();
        _channelGate.Dispose();
        _stopRequested.Dispose();
        _handlerAbort.Dispose();
    }
}
