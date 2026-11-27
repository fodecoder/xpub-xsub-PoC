using System.Diagnostics;

namespace OrderEvents.PublisherApi;

internal static class Correlation
{
    public const string HeaderName = "X-Correlation-Id";
    public const int MaxLength = 128;

    private static readonly object ItemKey = new();

    /// <summary>1 to 128 visible ASCII characters (no spaces or control characters), so the value is
    /// safe to echo in a header and to propagate as AMQP correlation-id.</summary>
    public static bool IsValid(string? value) =>
        value is { Length: > 0 and <= MaxLength } && value.All(c => c is >= '!' and <= '~');

    public static string Get(HttpContext context) =>
        Find(context) ?? throw new InvalidOperationException("CorrelationMiddleware has not run for this request.");

    public static string? Find(HttpContext context) =>
        context.Items.TryGetValue(ItemKey, out var value) ? value as string : null;

    internal static void Set(HttpContext context, string correlationId) => context.Items[ItemKey] = correlationId;
}

/// <summary>
/// Outermost middleware: resolves the correlation id (client header or a new one), echoes it on
/// every response, including error responses, and writes one log line per request. Serilog request
/// logging would need Serilog.AspNetCore, which the PoC does not reference.
/// </summary>
internal sealed class CorrelationMiddleware(RequestDelegate next, ILogger<CorrelationMiddleware> logger)
{
    public async Task InvokeAsync(HttpContext context)
    {
        var supplied = context.Request.Headers[Correlation.HeaderName].ToString();
        var suppliedIsValid = Correlation.IsValid(supplied);
        var correlationId = suppliedIsValid ? supplied : Guid.CreateVersion7().ToString("D");
        Correlation.Set(context, correlationId);

        // OnStarting instead of setting the header now: the exception handler clears the response
        // headers before writing the problem details.
        context.Response.OnStarting(
            static state =>
            {
                var (httpContext, id) = ((HttpContext, string))state;
                httpContext.Response.Headers[Correlation.HeaderName] = id;
                return Task.CompletedTask;
            },
            (context, correlationId));

        using var scope = logger.BeginScope(new Dictionary<string, object?> { ["CorrelationId"] = correlationId });
        if (supplied.Length > 0 && !suppliedIsValid)
        {
            logger.LogWarning(
                "Ignored invalid {HeaderName} header (length {Length}); using {CorrelationId}",
                Correlation.HeaderName, supplied.Length, correlationId);
        }

        var started = Stopwatch.GetTimestamp();
        try
        {
            await next(context).ConfigureAwait(false);
        }
        finally
        {
            var elapsedMs = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            var status = context.Response.StatusCode;
            var level = status >= StatusCodes.Status500InternalServerError
                ? LogLevel.Warning
                : context.Request.Path.StartsWithSegments(ApiRoutes.Health, StringComparison.OrdinalIgnoreCase)
                    ? LogLevel.Debug // probes would otherwise flood the log
                    : LogLevel.Information;
            logger.Log(
                level,
                "HTTP {Method} {Path} responded {StatusCode} in {ElapsedMs:0.0} ms",
                context.Request.Method, context.Request.Path.Value, status, elapsedMs);
        }
    }
}
