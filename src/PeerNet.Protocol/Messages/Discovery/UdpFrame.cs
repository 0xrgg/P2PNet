namespace PeerNet.Protocol.Messages.Discovery;

public class UdpFrame
{
    public UdpProtocol Protocol { get; set; }
    public Guid NodeId { get; set; }

    /// <summary>
    /// Address the sender accepts TCP connections on, when it is pinned to one interface.
    /// Null means it listens on every interface, so the datagram's source address can be dialled.
    /// </summary>
    public string? Address { get; set; }
}
