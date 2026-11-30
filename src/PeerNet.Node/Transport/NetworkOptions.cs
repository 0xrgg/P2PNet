using System.Net;

namespace PeerNet.Node.Transport;

public sealed class NetworkOptions
{
    /// <summary>
    /// Local IPv4 address to accept peer connections on. Leave unset (the default) to listen on every
    /// interface: no configuration, and it works when several interfaces share one network.
    /// Set it to pin the node to one interface
    /// </summary>
    public IPAddress? ListenAddress { get; set; }

    /// <summary>
    /// Name (e.g. "Ethernet") or ID of the interface to pin the node to; its IPv4 address is used.
    /// Easier to keep stable than <see cref="ListenAddress"/> when the address comes from DHCP.
    /// Set this or <see cref="ListenAddress"/>, not both.
    /// </summary>
    public string? Interface { get; set; }
}
