using Microsoft.Extensions.Logging;
using Names = OrderEvents.Contracts.Topology;

namespace OrderEvents.Messaging;

public sealed record BrokerHealthResult(bool IsHealthy, string Description);

public interface IBrokerHealth
{
    /// <summary>Healthy when the connection is open and the exchange exists. Never throws except
    /// for cancellation by <paramref name="cancellationToken"/>; bounded by a 5 s timeout.</summary>
    Task<BrokerHealthResult> CheckAsync(CancellationToken cancellationToken = default);
}

internal sealed class BrokerHealth(RabbitConnectionProvider connections, ILogger<BrokerHealth> logger) : IBrokerHealth
{
    internal static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    public async Task<BrokerHealthResult> CheckAsync(CancellationToken cancellationToken = default)
    {
        // Does not trigger a connection attempt: a health probe must answer quickly, and the
        // background warm-up owns (re)connecting.
        if (connections.CurrentConnection is not { } connection)
        {
            return new BrokerHealthResult(false, "Not connected to RabbitMQ.");
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(Timeout);
        try
        {
            await TopologyDeclarer.VerifyExchangesAsync(connection, [Names.Exchange], cts.Token).ConfigureAwait(false);
            return new BrokerHealthResult(true, "Connected; exchange present.");
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return new BrokerHealthResult(false, "RabbitMQ did not answer within the health timeout.");
        }
        catch (TopologyMissingException ex)
        {
            return new BrokerHealthResult(false, ex.Message);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Broker health check failed");
            return new BrokerHealthResult(false, "Broker check failed: " + ex.GetType().Name);
        }
    }
}
