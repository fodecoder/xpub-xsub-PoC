using System.Security.Cryptography;
using System.Text;
using OrderEvents.Contracts;

namespace OrderEvents.Messaging;

/// <summary>
/// Deterministic MessageIds. In this domain an order has at most one OrderCreated and one
/// OrderCancelled, so (event type, OrderId) identifies the event: publishing it again, from any
/// process or after any number of retries, yields the same MessageId and consumers deduplicate it.
/// Name-based UUIDv8 with SHA-256 as in RFC 9562 section 5.8 / Appendix B.2 (section 5.5: name-based
/// UUIDs from SHA-256 MUST NOT use UUIDv5 and MUST be UUIDv8). See docs/adr/0011.
/// </summary>
public static class MessageIds
{
    /// <summary>Fixed namespace of OrderEvents message ids. Changing it changes every id: never do it.</summary>
    public static readonly Guid Namespace = new("5d1f6c3e-9a47-4b8e-8f2a-0c6e1b7d4a93");

    public static string For(IOrderEvent orderEvent)
    {
        ArgumentNullException.ThrowIfNull(orderEvent);
        var name = EventTypes.For(orderEvent.GetType()) + "/" + orderEvent.OrderId.ToString("D");
        return NameBasedV8(Namespace, name).ToString("D");
    }

    /// <summary>RFC 9562 Appendix B.2: SHA-256(namespace octets in network order || name octets),
    /// first 128 bits, version nibble = 8, variant bits = 0b10.</summary>
    public static Guid NameBasedV8(Guid namespaceId, string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        var nameBytes = Encoding.UTF8.GetBytes(name);
        var input = new byte[16 + nameBytes.Length];
        namespaceId.TryWriteBytes(input, bigEndian: true, out _);
        nameBytes.CopyTo(input, 16);

        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(input, hash);
        var uuid = hash[..16];
        uuid[6] = (byte)((uuid[6] & 0x0F) | 0x80);
        uuid[8] = (byte)((uuid[8] & 0x3F) | 0x80);
        return new Guid(uuid, bigEndian: true);
    }
}
