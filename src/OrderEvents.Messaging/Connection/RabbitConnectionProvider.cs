using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using OrderEvents.Messaging.Security;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace OrderEvents.Messaging;

/// <summary>Identity of the running service; registered by AddOrderEventsDefaults.</summary>
public sealed record OrderEventsServiceInfo(string ServiceName, string Version);

/// <summary>
/// One long-lived, auto-recovering <see cref="IConnection"/> per process (RabbitMQ recommends
/// long-lived connections; channels are cheap). Lazily opened; the first open retries with capped
/// backoff until it succeeds or the caller cancels, because services may start before the broker.
/// Once open, the client's automatic recovery takes over.
/// </summary>
public sealed class RabbitConnectionProvider : IAsyncDisposable
{
    private readonly RabbitMqOptions _options;
    private readonly string _userName;
    private readonly string _clientProvidedName;
    private readonly ILogger<RabbitConnectionProvider> _logger;
    private static readonly TimeSpan CloseTimeout = TimeSpan.FromSeconds(5);
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IConnection? _connection;
    private bool _disposed;

    public RabbitConnectionProvider(
        IOptions<RabbitMqOptions> options, OrderEventsServiceInfo serviceInfo, ILogger<RabbitConnectionProvider> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serviceInfo);
        _options = options.Value;
        _logger = logger;
        _userName = _options.UserName is { Length: > 0 } user
            ? user
            : throw new InvalidOperationException("RabbitMq:UserName is not set. AddOrderEventsPublisher/AddOrderEventsConsumer set a default.");
        _clientProvidedName = _options.ClientProvidedName is { Length: > 0 } name ? name : serviceInfo.ServiceName;
    }

    public string UserName => _userName;

    /// <summary>The connection if it has been opened and is currently open; never blocks.</summary>
    public IConnection? CurrentConnection => _connection is { IsOpen: true } c ? c : null;

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_connection is { } existing)
        {
            // Returned even while recovering: the client queues recovery, and callers handle
            // AlreadyClosedException per operation.
            return existing;
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _connection ??= await ConnectWithRetryAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<IConnection> ConnectWithRetryAsync(CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _options.Host,
            Port = _options.AmqpPort,
            VirtualHost = _options.VirtualHost,
            UserName = _userName,
            Password = ResolvePassword(),
            ClientProvidedName = _clientProvidedName,
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = _options.NetworkRecoveryInterval,
        };

        for (var attempt = 1; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
                Subscribe(connection);
                _logger.LogInformation(
                    "Connected to RabbitMQ {Host}:{AmqpPort} vhost {VirtualHost} as {UserName} after {Attempt} attempt(s)",
                    _options.Host, _options.AmqpPort, _options.VirtualHost, _userName, attempt);
                return connection;
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                var delay = RetryPolicy.Backoff(attempt, TimeSpan.FromSeconds(1), _options.MaxConnectBackoff);
                _logger.LogWarning(
                    ex,
                    "Connection attempt {Attempt} to RabbitMQ {Host}:{AmqpPort} vhost {VirtualHost} failed; retrying in {Delay}",
                    attempt, _options.Host, _options.AmqpPort, _options.VirtualHost, delay);
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private string ResolvePassword()
    {
        if (_options.Password is { Length: > 0 } configured)
        {
            _logger.LogWarning("Using the broker password from configuration for {UserName}: allowed for development and tests only", _userName);
            return configured;
        }

        if (!OperatingSystem.IsWindows())
        {
            throw new PlatformNotSupportedException("Credential files are Windows-only; set RabbitMq:Password for development.");
        }

        _logger.LogInformation("Reading the broker password of {UserName} from {CredentialFile}", _userName, CredentialStore.PathFor(_userName));
        return CredentialStore.Read(_userName).Password;
    }

    private void Subscribe(IConnection connection)
    {
        connection.ConnectionShutdownAsync += (_, args) =>
        {
            if (args.Initiator == ShutdownInitiator.Application)
            {
                _logger.LogInformation("RabbitMQ connection closed by the application");
            }
            else
            {
                _logger.LogWarning(
                    "RabbitMQ connection lost ({Initiator} {ReplyCode} {ReplyText}); automatic recovery will retry every {Interval}",
                    args.Initiator, args.ReplyCode, args.ReplyText, _options.NetworkRecoveryInterval);
            }

            return Task.CompletedTask;
        };
        connection.RecoverySucceededAsync += (_, _) =>
        {
            _logger.LogInformation("RabbitMQ connection recovered");
            return Task.CompletedTask;
        };
        connection.ConnectionRecoveryErrorAsync += (_, args) =>
        {
            _logger.LogError(args.Exception, "RabbitMQ connection recovery attempt failed");
            return Task.CompletedTask;
        };
        connection.ConnectionBlockedAsync += (_, args) =>
        {
            // A resource alarm (memory/disk) blocks publishers: confirms will time out until cleared.
            _logger.LogWarning("RabbitMQ blocked the connection: {Reason}", args.Reason);
            return Task.CompletedTask;
        };
        connection.ConnectionUnblockedAsync += (_, _) =>
        {
            _logger.LogInformation("RabbitMQ unblocked the connection");
            return Task.CompletedTask;
        };
        connection.CallbackExceptionAsync += (_, args) =>
        {
            _logger.LogError(args.Exception, "Exception in a RabbitMQ connection callback");
            return Task.CompletedTask;
        };
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_connection is { } connection)
        {
            // Bounded on purpose: in the integration tests RabbitMQ.Client 7.3.0 intermittently failed or
            // hung in CloseAsync (up to its 30 s default) and then spent 20 s in DisposeAsync, which would
            // overrun the Windows service stop budget (docs/adr/0011). Unacked messages are requeued by
            // the broker whichever way the socket goes away, so aborting loses nothing.
            try
            {
                await connection.CloseAsync(CloseTimeout).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "RabbitMQ connection close failed or exceeded {Timeout}; aborting it", CloseTimeout);
                try
                {
                    await connection.AbortAsync(CloseTimeout).ConfigureAwait(false);
                }
                catch (Exception abortEx)
                {
                    _logger.LogDebug(abortEx, "Ignoring error while aborting the RabbitMQ connection");
                }
            }

            var dispose = connection.DisposeAsync().AsTask();
            if (await Task.WhenAny(dispose, Task.Delay(CloseTimeout)).ConfigureAwait(false) != dispose)
            {
                _logger.LogWarning("RabbitMQ connection dispose did not finish within {Timeout}; continuing shutdown", CloseTimeout);
            }
        }

        _gate.Dispose();
    }
}
