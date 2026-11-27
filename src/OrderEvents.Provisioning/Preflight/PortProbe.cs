using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using OrderEvents.Messaging;
using OrderEvents.Provisioning.Management;

namespace OrderEvents.Provisioning.Preflight;

/// <summary>What is listening on a local port. Seam for unit tests.</summary>
internal interface IPortProbe
{
    bool IsInUse(int port);

    /// <summary>Process name and PID of the listener, when Windows reports it.</summary>
    (string Name, int Pid)? Owner(int port);

    /// <summary>True when the port answers the AMQP 0-9-1 handshake as RabbitMQ.</summary>
    Task<bool> IsRabbitMqAmqpAsync(int port, CancellationToken ct);

    /// <summary>True when the port answers like the RabbitMQ management plugin.</summary>
    Task<bool> IsRabbitMqManagementAsync(int port, CancellationToken ct);
}

internal sealed partial class SystemPortProbe : IPortProbe
{
    public bool IsInUse(int port) => PortValidator.IsInUse(port);

    public (string Name, int Pid)? Owner(int port)
    {
        var pid = ListenerPids(AddressFamilyInet, 24, 20, 8).Concat(ListenerPids(AddressFamilyInet6, 56, 52, 20))
            .Where(p => p.Port == port)
            .Select(p => (int?)p.Pid)
            .FirstOrDefault();
        if (pid is null)
        {
            return null;
        }

        try
        {
            using var process = Process.GetProcessById(pid.Value);
            return (process.ProcessName, pid.Value);
        }
        catch (ArgumentException)
        {
            return null;
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    public async Task<bool> IsRabbitMqAmqpAsync(int port, CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        try
        {
            using var tcp = new TcpClient();
            await tcp.ConnectAsync("127.0.0.1", port, timeout.Token).ConfigureAwait(false);
            var stream = tcp.GetStream();

            // Protocol header "AMQP" 0 0 9 1: a RabbitMQ node answers with connection.start whose
            // server-properties contain product = "RabbitMQ". We then just close the socket.
            await stream.WriteAsync("AMQP\0\0\u0009\u0001"u8.ToArray(), timeout.Token).ConfigureAwait(false);
            var buffer = new byte[4096];
            var total = 0;
            while (total < buffer.Length)
            {
                var read = await stream.ReadAsync(buffer.AsMemory(total), timeout.Token).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                total += read;
                if (Encoding.ASCII.GetString(buffer, 0, total).Contains("RabbitMQ", StringComparison.Ordinal))
                {
                    return true;
                }
            }

            return false;
        }
        catch (Exception ex) when (ex is SocketException or IOException or OperationCanceledException)
        {
            return false;
        }
    }

    public async Task<bool> IsRabbitMqManagementAsync(int port, CancellationToken ct)
    {
        using var factory = new HttpManagementClientFactory("127.0.0.1", port, TimeSpan.FromSeconds(5));
        return await factory.ProbeAsync(ct).ConfigureAwait(false);
    }

    private const int AddressFamilyInet = 2;
    private const int AddressFamilyInet6 = 23;
    private const int TcpTableOwnerPidListener = 3;

    /// <summary>
    /// GetExtendedTcpTable(TCP_TABLE_OWNER_PID_LISTENER): the only documented way to map a
    /// listening port to a PID without admin rights (netstat -ano does the same).
    /// Row layouts: MIB_TCPROW_OWNER_PID (24 bytes, port at 8) and MIB_TCP6ROW_OWNER_PID (56 bytes, port at 20).
    /// </summary>
    private static List<(int Port, int Pid)> ListenerPids(int family, int rowSize, int pidOffset, int portOffset)
    {
        var result = new List<(int, int)>();
        var size = 0;
        _ = GetExtendedTcpTable(IntPtr.Zero, ref size, false, family, TcpTableOwnerPidListener, 0);
        if (size == 0)
        {
            return result;
        }

        var table = Marshal.AllocHGlobal(size);
        try
        {
            if (GetExtendedTcpTable(table, ref size, false, family, TcpTableOwnerPidListener, 0) != 0)
            {
                return result;
            }

            var rows = Marshal.ReadInt32(table);
            for (var i = 0; i < rows; i++)
            {
                var row = table + 4 + (i * rowSize);
                var rawPort = (uint)Marshal.ReadInt32(row + portOffset);
                var port = (int)(((rawPort & 0xFF) << 8) | ((rawPort >> 8) & 0xFF));
                result.Add((port, Marshal.ReadInt32(row + pidOffset)));
            }
        }
        finally
        {
            Marshal.FreeHGlobal(table);
        }

        return result;
    }

    [LibraryImport("iphlpapi.dll")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
    private static partial uint GetExtendedTcpTable(IntPtr table, ref int size, [MarshalAs(UnmanagedType.Bool)] bool order, int family, int tableClass, uint reserved);
}
