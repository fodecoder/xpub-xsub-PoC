using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using OrderEvents.Contracts;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace OrderEvents.Messaging;

/// <summary>Configuration section <c>Publisher</c>.</summary>
public sealed class PublisherOptions
{
    public const string SectionName = "Publisher";

    public int MaxAttempts { get; set; } = 3;

    public TimeSpan InitialBackoff { get; set; } = TimeSpan.FromMilliseconds(200);

    public TimeSpan MaxBackoff { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Per-attempt bound for obtaining a channel, publishing and receiving the broker confirm.</summary>
    public TimeSpan AttemptTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Per-attempt bound for waiting until the (single) publishing channel is free. Separate from
    /// <see cref="AttemptTimeout"/>: waiting behind other publishes says nothing about broker health.</summary>
    public TimeSpan ChannelWaitTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Open the broker connection in the background at host start (default). Disable it in
    /// tests or hosts that must not touch the broker until the first publish.</summary>
    public bool WarmUpConnection { get; set; } = true;
}

internal sealed class PublisherOptionsValidator : IValidateOptions<PublisherOptions>
{
    public ValidateOptionsResult Validate(string? name, PublisherOptions options) =>
        options.MaxAttempts < 1 || options.InitialBackoff < TimeSpan.Zero || options.MaxBackoff < options.InitialBackoff
            || options.AttemptTimeout <= TimeSpan.Zero || options.ChannelWaitTimeout <= TimeSpan.Zero
            ? ValidateOptionsResult.Fail("Publisher: MaxAttempts >= 1, 0 <= InitialBackoff <= MaxBackoff, AttemptTimeout > 0, ChannelWaitTimeout > 0.")
            : ValidateOptionsResult.Success;
}

/// <summary>Outcome of a confirmed publish.</summary>
public sealed record PublishedEvent(string MessageId, string CorrelationId, string EventType, int Attempts);

public enum PublishFailureReason
{
    /// <summary>Every attempt was nacked, timed out or hit a connection/channel error.</summary>
    RetriesExhausted,

    /// <summary>basic.return: no queue is bound to the exchange (provisioning missing). Not retried.</summary>
    Unroutable,

    /// <summary>The exchange does not exist (provisioning missing). Not retried.</summary>
    TopologyMissing,
}

/// <summary>The broker did not take responsibility for the event. The caller must report failure
/// (e.g. HTTP 503); retrying with the same event may produce a duplicate that consumers dedupe.</summary>
public sealed class PublishFailedException : Exception
{
    public PublishFailedException(string messageId, PublishFailureReason reason, int attempts, Exception? innerException)
        : base($"Event {messageId} was not confirmed by the broker ({reason}, {attempts} attempt(s)).", innerException)
    {
        MessageId = messageId;
        Reason = reason;
        Attempts = attempts;
    }

    public PublishFailedException()
    {
        MessageId = string.Empty;
    }

    public PublishFailedException(string message)
        : base(message)
    {
        MessageId = string.Empty;
    }

    public PublishFailedException(string message, Exception innerException)
        : base(message, innerException)
    {
        MessageId = string.Empty;
    }

    public string MessageId { get; }

    public PublishFailureReason Reason { get; }

    public int Attempts { get; }
}

public interface IEventPublisher
{
    /// <summary>
    /// Publishes a persistent event and returns only after the broker confirmed it (ack).
    /// </summary>
    /// <param name="correlationId">Propagated as AMQP correlation-id; a new one is generated when null.</param>
    /// <remarks>The MessageId is <see cref="MessageIds.For(IOrderEvent)"/>: deterministic per
    /// (event type, order), so a caller that retries the same event (e.g. after HTTP 503) produces a
    /// duplicate that consumers deduplicate (docs/adr/0011).</remarks>
    /// <exception cref="PublishFailedException">The broker did not confirm the event.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> was cancelled.</exception>
    Task<PublishedEvent> PublishAsync(IOrderEvent orderEvent, string? correlationId, CancellationToken cancellationToken);

    /// <summary>
    /// Same as <see cref="PublishAsync(IOrderEvent, string?, CancellationToken)"/> with an explicit
    /// MessageId, for future event types that can occur many times per aggregate. The caller must keep
    /// it stable across its own retries. Null selects the deterministic default.
    /// </summary>
    /// <remarks>Default implementation so existing implementations (test fakes) stay source-compatible.</remarks>
    Task<PublishedEvent> PublishAsync(IOrderEvent orderEvent, string? correlationId, string? messageId, CancellationToken cancellationToken) =>
        messageId is null
            ? PublishAsync(orderEvent, correlationId, cancellationToken)
            : throw new NotSupportedException(GetType().Name + " does not support explicit message ids.");
}

/// <summary>
/// Publisher with confirms and mandatory routing. One channel guarded by a semaphore: the
/// .NET client guide says publishing channels must not be shared by threads, and the PoC rate does
/// not need a pool (docs/adr/0011). The confirm is awaited inside the lock, so a publish that
/// timed out cannot leave an outstanding confirm that a later publish would misattribute.
/// </summary>
public sealed class ConfirmingPublisher : IEventPublisher, IAsyncDisposable
{
    private readonly RabbitConnectionProvider _connections;
    private readonly PublisherOptions _options;
    private readonly OrderEventsServiceInfo _serviceInfo;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ConfirmingPublisher> _logger;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IChannel? _channel;
    private int _disposed;
    private int _channelsCreated;
    private int _channelResets;

    public ConfirmingPublisher(
        RabbitConnectionProvider connections,
        IOptions<PublisherOptions> options,
        OrderEventsServiceInfo serviceInfo,
        TimeProvider timeProvider,
        ILogger<ConfirmingPublisher> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _connections = connections;
        _options = options.Value;
        _serviceInfo = serviceInfo;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    public Task<PublishedEvent> PublishAsync(IOrderEvent orderEvent, string? correlationId, CancellationToken cancellationToken) =>
        PublishAsync(orderEvent, correlationId, messageId: null, cancellationToken);

    public async Task<PublishedEvent> PublishAsync(IOrderEvent orderEvent, string? correlationId, string? messageId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(orderEvent);
        if (messageId is not null && string.IsNullOrWhiteSpace(messageId))
        {
            throw new ArgumentException("An explicit message id must not be blank.", nameof(messageId));
        }

        var eventType = EventTypes.For(orderEvent.GetType());
        var body = EventJson.Serialize(orderEvent);

        // Same MessageId on every attempt of this call and on every later call for the same event: a
        // publish that reached the queues but whose confirm was lost (here or in the caller's retry
        // after a 503) becomes a duplicate that the consumers' dedup store absorbs.
        messageId ??= MessageIds.For(orderEvent);
        var correlation = string.IsNullOrWhiteSpace(correlationId) ? Guid.CreateVersion7().ToString("D") : correlationId;
        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = messageId,
            CorrelationId = correlation,
            Type = eventType,
            ContentType = EventJson.ContentType,
            ContentEncoding = EventJson.ContentEncoding,
            AppId = _serviceInfo.ServiceName,
            Timestamp = new AmqpTimestamp(_timeProvider.GetUtcNow().ToUnixTimeSeconds()),
            Headers = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [MessageHeaders.Producer] = _serviceInfo.ServiceName,
            },
        };

        using var scope = _logger.BeginScope(new Dictionary<string, object?>
        {
            ["MessageId"] = messageId,
            ["CorrelationId"] = correlation,
            ["EventType"] = eventType,
        });

        Exception? lastError = null;
        for (var attempt = 1; attempt <= _options.MaxAttempts; attempt++)
        {
            try
            {
                await PublishOnceAsync(properties, body, cancellationToken).ConfigureAwait(false);
                _logger.LogInformation(
                    "Published {EventType} {MessageId} for order {OrderId}; confirmed by the broker at attempt {Attempt}",
                    eventType, messageId, orderEvent.OrderId, attempt);
                return new PublishedEvent(messageId, correlation, eventType, attempt);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (PublishReturnException ex)
            {
                _logger.LogError(
                    ex,
                    "Event {MessageId} is unroutable: no queue is bound to exchange {Exchange} ({ReplyCode} {ReplyText})",
                    messageId, Topology.Exchange, ex.ReplyCode, ex.ReplyText);
                throw new PublishFailedException(messageId, PublishFailureReason.Unroutable, attempt, ex);
            }
            catch (TopologyMissingException ex)
            {
                _logger.LogError(ex, "Cannot publish {MessageId}: exchange {Exchange} is missing", messageId, Topology.Exchange);
                throw new PublishFailedException(messageId, PublishFailureReason.TopologyMissing, attempt, ex);
            }
            catch (Exception ex)
            {
                lastError = ex;
                if (!RetryPolicy.ShouldRetry(attempt, _options.MaxAttempts))
                {
                    break;
                }

                var delay = RetryPolicy.Backoff(attempt, _options.InitialBackoff, _options.MaxBackoff);
                if (ex is PublisherBusyException)
                {
                    _logger.LogWarning(
                        "Publish attempt {Attempt}/{MaxAttempts} of {MessageId} did not get the channel within {Timeout} (publisher busy); retrying in {Delay}",
                        attempt, _options.MaxAttempts, messageId, _options.ChannelWaitTimeout, delay);
                }
                else
                {
                    _logger.LogWarning(
                        ex,
                        "Publish attempt {Attempt}/{MaxAttempts} of {MessageId} not confirmed; retrying in {Delay}",
                        attempt, _options.MaxAttempts, messageId, delay);
                }
                await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
            }
        }

        _logger.LogError(
            lastError,
            "Event {MessageId} not confirmed after {MaxAttempts} attempts; the caller must report the failure",
            messageId, _options.MaxAttempts);
        throw new PublishFailedException(messageId, PublishFailureReason.RetriesExhausted, _options.MaxAttempts, lastError);
    }

    private async Task PublishOnceAsync(BasicProperties properties, byte[] body, CancellationToken cancellationToken)
    {
        // Waiting for the channel is bounded separately from the confirm: under load a call may wait
        // behind others, which says nothing about the health of the channel and must never reset it.
        using (var gateCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
        {
            gateCts.CancelAfter(_options.ChannelWaitTimeout);
            try
            {
                await _gate.WaitAsync(gateCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
            {
                throw new PublisherBusyException(_options.ChannelWaitTimeout, ex);
            }
        }

        try
        {
            using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            attemptCts.CancelAfter(_options.AttemptTimeout);
            var token = attemptCts.Token;
            try
            {
                var channel = await GetChannelAsync(token).ConfigureAwait(false);

                // With confirmation tracking enabled the call completes on basic.ack, throws
                // PublishException on basic.nack and PublishReturnException on basic.return (mandatory).
                await channel.BasicPublishAsync(
                    Topology.Exchange, TopologyArguments.FanoutRoutingKey, mandatory: true,
                    basicProperties: properties, body: body, cancellationToken: token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not PublishReturnException and not TopologyMissingException)
            {
                // Still holding the gate: the channel being aborted is the one this attempt used, never
                // one that a concurrent call has just recreated. Its confirm state is unknown after a
                // nack, timeout, cancellation or channel error, and a fresh channel is cheap.
                await AbortChannelHoldingGateAsync().ConfigureAwait(false);
                if (ex is OperationCanceledException && !cancellationToken.IsCancellationRequested)
                {
                    throw new TimeoutException($"No broker confirm within {_options.AttemptTimeout}.", ex);
                }

                throw;
            }
        }
        finally
        {
            _gate.Release();
        }
    }
    private async Task<IChannel> GetChannelAsync(CancellationToken cancellationToken)
    {
        if (_channel is { IsOpen: true } open)
        {
            return open;
        }

        if (_channel is not null)
        {
            await _channel.DisposeAsync().ConfigureAwait(false);
            _channel = null;
        }

        var connection = await _connections.GetConnectionAsync(cancellationToken).ConfigureAwait(false);

        // The publisher user only has write on the exchange: a passive check is all it can do,
        // and it turns a missing exchange into a clear error instead of a channel 404.
        await TopologyDeclarer.VerifyExchangesAsync(connection, [Topology.Exchange], cancellationToken).ConfigureAwait(false);

        _channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true),
            cancellationToken).ConfigureAwait(false);
        Interlocked.Increment(ref _channelsCreated);
        return _channel;
    }

    private async Task AbortChannelHoldingGateAsync()
    {
        if (_channel is not { } channel)
        {
            return;
        }

        _channel = null;
        Interlocked.Increment(ref _channelResets);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await channel.AbortAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Ignoring error while aborting a failed publisher channel");
        }

        await channel.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>Diagnostics for tests and support: channels opened and channels discarded after a failure.</summary>
    internal (int Created, int Resets) ChannelStatistics => (Volatile.Read(ref _channelsCreated), Volatile.Read(ref _channelResets));
    public async ValueTask DisposeAsync()
    {
        // DI disposes this instance twice: once as ConfirmingPublisher, once via the IEventPublisher factory.
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            await AbortChannelHoldingGateAsync().ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }

        _gate.Dispose();
    }
}

/// <summary>An attempt could not obtain the publishing channel in time (other publishes ahead of it).
/// Retried like other failures, but never a reason to discard the channel.</summary>
internal sealed class PublisherBusyException(TimeSpan timeout, Exception innerException)
    : TimeoutException($"The publishing channel was not available within {timeout}.", innerException);