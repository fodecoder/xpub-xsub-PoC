namespace OrderEvents.Contracts;

/// <summary>Marker for every event published on the orderevents exchange.</summary>
public interface IOrderEvent
{
    Guid OrderId { get; }
}

/// <summary>Published by the Publisher API when POST /orders succeeds.</summary>
public sealed record OrderCreated(
    Guid OrderId,
    string CustomerId,
    decimal Amount,
    string Currency,
    DateTimeOffset CreatedAt) : IOrderEvent;

/// <summary>Published by the Publisher API when POST /orders/{id}/cancel succeeds.</summary>
public sealed record OrderCancelled(
    Guid OrderId,
    string Reason,
    DateTimeOffset CancelledAt) : IOrderEvent;
