using System.Globalization;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;

namespace OrderEvents.Messaging;

public enum PortCheckResult
{
    Available,
    OutOfRange,
    InUse,
}

/// <summary>
/// Port checks shared by service option validation and the provisioning preflight.
/// "In use" means a local TCP listener already owns the port. During an upgrade the listener may be
/// the RabbitMQ instance being upgraded: callers decide whether that is acceptable.
/// </summary>
public static class PortValidator
{
    public const int MinPort = IPEndPoint.MinPort + 1;
    public const int MaxPort = IPEndPoint.MaxPort;

    public static bool IsInRange(int port) => port is >= MinPort and <= MaxPort;

    /// <summary>Parses a decimal port number; rejects signs, whitespace and out-of-range values.</summary>
    public static bool TryParse(string? text, out int port)
    {
        port = 0;
        if (string.IsNullOrEmpty(text) || !text.All(char.IsAsciiDigit))
        {
            return false;
        }

        return int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out port) && IsInRange(port);
    }

    public static PortCheckResult Check(int port)
    {
        if (!IsInRange(port))
        {
            return PortCheckResult.OutOfRange;
        }

        return IsInUse(port) ? PortCheckResult.InUse : PortCheckResult.Available;
    }

    public static bool IsInUse(int port)
    {
        if (!IsInRange(port))
        {
            throw new ArgumentOutOfRangeException(nameof(port), port, "Port out of range.");
        }

        // The listener table catches listeners bound to a specific address (e.g. 127.0.0.1) that
        // a wildcard bind attempt below would not collide with on Windows.
        if (IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners().Any(e => e.Port == port))
        {
            return true;
        }

        return !CanBind(IPAddress.Any, port) || (Socket.OSSupportsIPv6 && !CanBind(IPAddress.IPv6Any, port));
    }

    private static bool CanBind(IPAddress address, int port)
    {
        var listener = new TcpListener(address, port);
        try
        {
            // Exclusive use makes the check fail even when the other socket allows address reuse.
            listener.ExclusiveAddressUse = true;
            listener.Start();
            return true;
        }
        catch (SocketException ex) when (ex.SocketErrorCode is SocketError.AddressAlreadyInUse or SocketError.AccessDenied)
        {
            return false;
        }
        finally
        {
            listener.Stop();
        }
    }
}
