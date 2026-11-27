namespace OrderEvents.Messaging;

/// <summary>Bounded exponential backoff, shared by publisher, consumer and connection retries.</summary>
public static class RetryPolicy
{
    /// <summary>
    /// Delay to wait after the failed attempt number <paramref name="attempt"/> (1-based):
    /// initial * 2^(attempt-1), capped at <paramref name="max"/>. Deterministic on purpose: with a single
    /// consumer per queue there is no thundering herd to spread with jitter, and tests stay exact.
    /// </summary>
    public static TimeSpan Backoff(int attempt, TimeSpan initial, TimeSpan max)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(initial, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(max, initial);

        // Doubling beyond 2^30 cannot be smaller than any sensible cap; stop early to avoid overflow.
        var exponent = Math.Min(attempt - 1, 30);
        var ticks = initial.Ticks * Math.Pow(2, exponent);
        return ticks >= max.Ticks ? max : TimeSpan.FromTicks((long)ticks);
    }

    /// <summary>True when another attempt is allowed after <paramref name="failedAttempt"/> failures.</summary>
    public static bool ShouldRetry(int failedAttempt, int maxAttempts) => failedAttempt < maxAttempts;
}
