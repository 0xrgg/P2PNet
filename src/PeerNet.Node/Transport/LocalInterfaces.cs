using System.Buffers.Binary;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;

namespace PeerNet.Node.Transport;

public static class LocalInterfaces
{
    /// <summary>
    /// IPv4 addresses on interfaces that are up, excluding loopback and tunnel adapters.
    /// </summary>
    public static IEnumerable<UnicastIPAddressInformation> GetIPv4Addresses()
    {
        return NetworkInterface.GetAllNetworkInterfaces()
            .Where(nic => nic.OperationalStatus == OperationalStatus.Up
                && nic.NetworkInterfaceType is not (NetworkInterfaceType.Loopback or NetworkInterfaceType.Tunnel))
            .SelectMany(nic => nic.GetIPProperties().UnicastAddresses)
            .Where(u => u.Address.AddressFamily == AddressFamily.InterNetwork);
    }

    /// <summary>
    /// The IPv4 address of the interface with this name (e.g. "Ethernet", "eth0") or ID
    /// (the GUID on Windows, with or without braces). Matching ignores case.
    /// </summary>
    public static IPAddress GetAddressOfInterface(string nameOrId)
    {
        var all = NetworkInterface.GetAllNetworkInterfaces();

        var nic = all.FirstOrDefault(n => Matches(n, nameOrId))
            ?? throw new NetworkConfigurationException(
                $"No network interface has the name or ID '{nameOrId}'. Available interfaces:{Environment.NewLine}{Describe(all)}");

        if (nic.OperationalStatus != OperationalStatus.Up)
            throw new NetworkConfigurationException($"Network interface '{nic.Name}' is {nic.OperationalStatus}, not Up");

        return IPv4AddressesOf(nic).FirstOrDefault()
            ?? throw new NetworkConfigurationException($"Network interface '{nic.Name}' has no IPv4 address");
    }

    private static bool Matches(NetworkInterface nic, string value)
    {
        value = value.Trim();

        return string.Equals(nic.Name, value, StringComparison.OrdinalIgnoreCase)
            || string.Equals(nic.Id.Trim('{', '}'), value.Trim('{', '}'), StringComparison.OrdinalIgnoreCase);
    }

    private static IEnumerable<IPAddress> IPv4AddressesOf(NetworkInterface nic)
    {
        return nic.GetIPProperties().UnicastAddresses
            .Select(u => u.Address)
            .Where(a => a.AddressFamily == AddressFamily.InterNetwork);
    }

    private static string Describe(IEnumerable<NetworkInterface> nics)
    {
        return string.Join(Environment.NewLine, nics
            .Where(n => n.NetworkInterfaceType != NetworkInterfaceType.Loopback && IPv4AddressesOf(n).Any())
            .Select(n => $"  {n.Name}  [{n.OperationalStatus}]  ID {n.Id}  {string.Join(", ", IPv4AddressesOf(n))}"));
    }

    /// <summary>
    /// The directed broadcast address of the subnet, for any prefix length (not just /24).
    /// </summary>
    public static IPAddress GetBroadcastAddress(IPAddress address, int prefixLength)
    {
        var ip = BinaryPrimitives.ReadUInt32BigEndian(address.GetAddressBytes());
        var hostBits = prefixLength >= 32 ? 0u : uint.MaxValue >> prefixLength;

        var bytes = new byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, ip | hostBits);
        return new IPAddress(bytes);
    }
}
