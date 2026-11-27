using Microsoft.AspNetCore.Http.HttpResults;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

namespace OrderEvents.PublisherApi;

internal static class ApiRoutes
{
    public const string Orders = "/orders";
    public const string CancelOrder = "/orders/{id:guid}/cancel";
    public const string Health = "/health";

}

/// <summary>Body of POST /orders. Every member is nullable so that a missing field becomes a
/// validation error with a field name instead of a JSON binding failure.</summary>
internal sealed record CreateOrderRequest(string? CustomerId, decimal? Amount, string? Currency, Guid? OrderId);

/// <summary>Body of POST /orders/{id}/cancel.</summary>
internal sealed record CancelOrderRequest(string? Reason);

/// <summary>202 body: the event is persisted by the broker (publisher confirm received).</summary>
internal sealed record OrderAcceptedResponse(Guid OrderId, string MessageId, string CorrelationId);

/// <summary>
/// Hand-written validation instead of the .NET 10 minimal API validation (AddValidation +
/// DataAnnotations): the rules are few, the messages stay explicit, and the result does not depend
/// on the validation source generator. Field names are camelCase, as in the JSON body.
/// </summary>
internal static class OrderValidation
{
    public const int MaxCustomerIdLength = 64;
    public const int MaxReasonLength = 256;
    public const decimal MaxAmount = 1_000_000m;

    public static Dictionary<string, string[]> Validate(CreateOrderRequest request)
    {
        var errors = new Dictionary<string, string[]>(StringComparer.Ordinal);
        if (string.IsNullOrWhiteSpace(request.CustomerId))
        {
            errors["customerId"] = ["customerId is required."];
        }
        else if (request.CustomerId.Length > MaxCustomerIdLength)
        {
            errors["customerId"] = [$"customerId must be at most {MaxCustomerIdLength} characters."];
        }

        if (request.Amount is not { } amount)
        {
            errors["amount"] = ["amount is required."];
        }
        else if (amount <= 0m || amount > MaxAmount)
        {
            errors["amount"] = [$"amount must be greater than 0 and at most {MaxAmount:0}."];
        }

        if (request.Currency is null || request.Currency.Length != 3 || !request.Currency.All(char.IsAsciiLetterUpper))
        {
            errors["currency"] = ["currency must be a 3-letter uppercase ISO 4217 code, e.g. EUR."];
        }

        if (request.OrderId == Guid.Empty)
        {
            errors["orderId"] = ["orderId must not be the empty GUID; omit it to get a new one."];
        }

        return errors;
    }

    public static Dictionary<string, string[]> Validate(Guid orderId, CancelOrderRequest request)
    {
        var errors = new Dictionary<string, string[]>(StringComparer.Ordinal);
        if (orderId == Guid.Empty)
        {
            errors["id"] = ["id must not be the empty GUID."];
        }

        if (string.IsNullOrWhiteSpace(request.Reason))
        {
            errors["reason"] = ["reason is required."];
        }
        else if (request.Reason.Length > MaxReasonLength)
        {
            errors["reason"] = [$"reason must be at most {MaxReasonLength} characters."];
        }

        return errors;
    }
}

internal static class OrderEndpoints
{
    /// <summary>Seconds suggested to clients in Retry-After when the broker did not confirm.</summary>
    public const int RetryAfterSeconds = 5;

    private const string LoggerCategory = "OrderEvents.PublisherApi.Orders";

    public static IEndpointRouteBuilder MapOrderEndpoints(this IEndpointRouteBuilder endpoints)
    {
        endpoints.MapPost(ApiRoutes.Orders, CreateOrderAsync);
        endpoints.MapPost(ApiRoutes.CancelOrder, CancelOrderAsync);
        return endpoints;
    }

    internal static async Task<Results<Accepted<OrderAcceptedResponse>, ValidationProblem, ProblemHttpResult>> CreateOrderAsync(
        CreateOrderRequest request,
        HttpContext httpContext,
        IEventPublisher publisher,
        TimeProvider timeProvider,
        ILoggerFactory loggerFactory)
    {
        var errors = OrderValidation.Validate(request);
        if (errors.Count > 0)
        {
            return TypedResults.ValidationProblem(errors);
        }

        var now = timeProvider.GetUtcNow();
        var orderEvent = new OrderCreated(
            request.OrderId ?? Guid.CreateVersion7(now),
            request.CustomerId!,
            request.Amount!.Value,
            request.Currency!,
            now);

        var outcome = await PublishAsync(orderEvent, httpContext, publisher, loggerFactory.CreateLogger(LoggerCategory)).ConfigureAwait(false);
        return outcome.Published is { } published
            ? TypedResults.Accepted((string?)null, Accepted(orderEvent, published))
            : outcome.Problem!;
    }

    internal static async Task<Results<Accepted<OrderAcceptedResponse>, ValidationProblem, ProblemHttpResult>> CancelOrderAsync(
        Guid id,
        CancelOrderRequest request,
        HttpContext httpContext,
        IEventPublisher publisher,
        TimeProvider timeProvider,
        ILoggerFactory loggerFactory)
    {
        var errors = OrderValidation.Validate(id, request);
        if (errors.Count > 0)
        {
            return TypedResults.ValidationProblem(errors);
        }

        var orderEvent = new OrderCancelled(id, request.Reason!, timeProvider.GetUtcNow());
        var outcome = await PublishAsync(orderEvent, httpContext, publisher, loggerFactory.CreateLogger(LoggerCategory)).ConfigureAwait(false);
        return outcome.Published is { } published
            ? TypedResults.Accepted((string?)null, Accepted(orderEvent, published))
            : outcome.Problem!;
    }

    private static OrderAcceptedResponse Accepted(IOrderEvent orderEvent, PublishedEvent published) =>
        new(orderEvent.OrderId, published.MessageId, published.CorrelationId);

    private static async Task<(PublishedEvent? Published, ProblemHttpResult? Problem)> PublishAsync(
        IOrderEvent orderEvent, HttpContext httpContext, IEventPublisher publisher, ILogger logger)
    {
        var correlationId = Correlation.Get(httpContext);
        try
        {
            // Deliberately not RequestAborted: once the event is handed to the broker, cancelling
            // would not take it back, it would only lose the outcome. Each publish is bounded by
            // Publisher:MaxAttempts x Publisher:AttemptTimeout.
            var published = await publisher.PublishAsync(orderEvent, correlationId, CancellationToken.None).ConfigureAwait(false);
            logger.LogInformation(
                "Order {OrderId} published as {MessageId} ({EventType}, attempts {Attempts})",
                orderEvent.OrderId, published.MessageId, published.EventType, published.Attempts);
            return (published, null);
        }
        catch (PublishFailedException ex)
        {
            logger.LogWarning(
                ex,
                "Order {OrderId}: event {MessageId} not confirmed by the broker ({Reason}, attempts {Attempts}); responding 503",
                orderEvent.OrderId, ex.MessageId, ex.Reason, ex.Attempts);
            httpContext.Response.Headers.RetryAfter = RetryAfterSeconds.ToString(System.Globalization.CultureInfo.InvariantCulture);

            // No exception text: it may contain broker details. The ids let support find the logs.
            return (null, TypedResults.Problem(
                statusCode: StatusCodes.Status503ServiceUnavailable,
                title: "The message broker did not accept the event.",
                detail: "The event was not confirmed by the message broker. Retry the request with the same orderId.",
                extensions: new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["orderId"] = orderEvent.OrderId,
                    ["messageId"] = ex.MessageId,
                    ["reason"] = ex.Reason.ToString(),
                }));
        }
    }
}
