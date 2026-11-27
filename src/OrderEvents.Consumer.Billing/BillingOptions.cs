using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace OrderEvents.Consumer.Billing;

/// <summary>Configuration section <c>Billing</c>.</summary>
public sealed class BillingOptions
{
    public const string SectionName = "Billing";

    /// <summary>
    /// DEMO ONLY, disabled (null) by default. When set, the first delivery of an OrderCreated whose
    /// amount equals this value terminates the process (Environment.FailFast) after the invoice row
    /// has been written but BEFORE the transaction commits and the message is acked. It shows that
    /// a crash loses nothing: the uncommitted invoice is discarded, the broker redelivers the
    /// message, and the restarted service issues the invoice exactly once. Only the first delivery
    /// (x-delivery-count 0) crashes, so the redelivery is processed normally instead of crashing
    /// in a loop until the queue's delivery limit dead-letters it. Never enable it in production.
    /// </summary>
    public decimal? SimulateCrashOnOrderAmount { get; set; }
}

/// <summary>Seam over process termination so the crash switch is testable without killing the test host.</summary>
internal interface IProcessTerminator
{
    [DoesNotReturn]
    void Terminate(string message);
}

internal sealed class FailFastProcessTerminator : IProcessTerminator
{
    // FailFast skips finally blocks, disposal and the SQLite commit: the closest in-process
    // equivalent of a power cut or a killed process.
    [DoesNotReturn]
    public void Terminate(string message) => Environment.FailFast(message);
}

/// <summary>Makes an enabled demo crash switch impossible to miss in the logs.</summary>
internal sealed class BillingStartupCheck(IOptions<BillingOptions> options, ILogger<BillingStartupCheck> logger) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (options.Value.SimulateCrashOnOrderAmount is { } amount)
        {
            logger.LogWarning(
                "DEMO crash switch {Setting} is enabled: the first delivery of an order with amount {Amount} will terminate the process",
                BillingOptions.SectionName + ":" + nameof(BillingOptions.SimulateCrashOnOrderAmount),
                amount);
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
