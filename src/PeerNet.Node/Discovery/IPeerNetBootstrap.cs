using System.Net;

namespace PeerNet.Node.Discovery
{
    public interface IPeerNetBootstrap
    {
        Task StartDiscovery(IPAddress listenAddress, Guid nodeId, CancellationToken cancellationToken);
    }
}