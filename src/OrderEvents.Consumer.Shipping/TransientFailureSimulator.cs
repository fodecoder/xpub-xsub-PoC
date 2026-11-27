using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Extensions.Options;

namespace OrderEvents.Consumer.Shipping;

/// <summary>Configuration section <c>Shipping</c>.</summary>
internal sealed class ShippingOptions
{
    public const string SectionName = "Shipping";

    /// <summary>
    /// DEMO ONLY. Number of simulated transient failures per MessageId before the handler succeeds,
    /// to show the in-process retry with backoff. 0 (default) disables it. Values greater than or
    /// equal to Consumer:MaxAttempts send every message to the DLQ.
    /// </summary>
    public int SimulateTransientFailures { get; set; }
}

/// <summary>
/// Simulates an unavailable downstream dependency (e.g. a carrier API) for the retry demo.
/// Attempts are counted in memory per MessageId: a restart resets them, which is fine for a demo
/// and keeps the simulation out of the dedup database. Read through IOptionsMonitor so support can
/// switch it on and off in override.json without restarting the service.
/// </summary>
internal sealed class TransientFailureSimulator(IOptionsMonitor<ShippingOptions> options, ILogger<TransientFailureSimulator> logger)
{
    private readonly ConcurrentDictionary<string, int> _attempts = new(StringComparer.Ordinal);

    /// <exception cref="SimulatedTransientFailureException">The configured failures for this message are not exhausted yet.</exception>
    public void ThrowIfFailureSimulated(string messageId)
    {
        var failures = options.CurrentValue.SimulateTransientFailures;
        if (failures <= 0)
        {
            _attempts.TryRemove(messageId, out _);
            return;
        }

        var attempt = _attempts.AddOrUpdate(messageId, 1, (_, n) => n + 1);
        if (attempt > failures)
        {
            // Forget the message once it passes, so the map only holds messages still failing
            // (or dead-lettered after exhausting Consumer:MaxAttempts).
            _attempts.TryRemove(messageId, out _);
            return;
        }

        logger.LogWarning(
            "Simulating transient failure {Attempt}/{SimulatedFailures} for {MessageId} (demo setting Shipping:SimulateTransientFailures)",
            attempt, failures, messageId);
        throw new SimulatedTransientFailureException(string.Create(
            CultureInfo.InvariantCulture,
            $"Simulated transient failure {attempt}/{failures} of the shipping dependency for message {messageId}."));
    }

    internal int PendingCount => _attempts.Count;
}

/// <summary>Thrown only by <see cref="TransientFailureSimulator"/>; retried like any transient error.</summary>
internal sealed class SimulatedTransientFailureException : Exception
{
    public SimulatedTransientFailureException()
    {
    }

    public SimulatedTransientFailureException(string message)
        : base(message)
    {
    }

    public SimulatedTransientFailureException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
