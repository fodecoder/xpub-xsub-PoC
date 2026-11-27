using Microsoft.AspNetCore.Http.HttpResults;
using OrderEvents.Messaging;

namespace OrderEvents.PublisherApi;

internal sealed record HealthResponse(string Status, string Broker);

/// <summary>
/// GET /health. A plain endpoint rather than ASP.NET Core health checks: there is a single check,
/// and the response shape ({status, broker}) would need a custom response writer anyway.
/// </summary>
internal static class HealthEndpoint
{
    public const string Healthy = "Healthy";
    public const string Unhealthy = "Unhealthy";

    public static IEndpointRouteBuilder MapHealthEndpoint(this IEndpointRouteBuilder endpoints)
    {
        endpoints.MapGet(ApiRoutes.Health, CheckAsync);
        return endpoints;
    }

    internal static async Task<Results<Ok<HealthResponse>, JsonHttpResult<HealthResponse>>> CheckAsync(
        HttpContext httpContext, IBrokerHealth brokerHealth)
    {
        // IBrokerHealth never throws except for cancellation and is bounded by its own timeout.
        var result = await brokerHealth.CheckAsync(httpContext.RequestAborted).ConfigureAwait(false);
        httpContext.Response.Headers.CacheControl = "no-store";
        return result.IsHealthy
            ? TypedResults.Ok(new HealthResponse(Healthy, result.Description))
            : TypedResults.Json(new HealthResponse(Unhealthy, result.Description), statusCode: StatusCodes.Status503ServiceUnavailable);
    }
}
