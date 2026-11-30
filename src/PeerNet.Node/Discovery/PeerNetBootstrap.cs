using Microsoft.Extensions.Logging;
using PeerNet.Node.Logging;
using PeerNet.Node.Transport;
using PeerNet.Protocol.Messages.Discovery;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text.Json;

namespace PeerNet.Node.Discovery;

public class PeerNetBootstrap : IPeerNetBootstrap
{
    private readonly IPeerConnector _connector;
    private readonly ILogger<PeerNetBootstrap> _logger;

    public PeerNetBootstrap(IPeerConnector connector, ILogger<PeerNetBootstrap> logger)
    {
        _connector = connector;
        _logger = logger;
    }

    private readonly ConcurrentDictionary<IPAddress, DateTime> _knownPeers = new();
    private IPAddress _listenAddress = IPAddress.Any;

    private UdpClient UdpClient { get; set; }

    public async Task StartDiscovery(IPAddress listenAddress, Guid nodeId, CancellationToken cancellationToken)
    {
        UdpClient = new UdpClient(new IPEndPoint(IPAddress.Any, 5000));
        _logger.LogInformation(LogEvents.Setup, "Discovery listening on UDP port {Port}", 5000);

        _listenAddress = listenAddress;
        UdpClient.EnableBroadcast = true;

        // Listen for announcements indefinitely in the background
        _ = ListenForPeernetAnnouncements(UdpClient, nodeId, cancellationToken);

        // Run the broadcast for 5 iterations and await its completion
        await BroadcastPeernetDiscovery(UdpClient, nodeId);

        _logger.LogInformation(LogEvents.Network, "Discovery broadcast complete");
    }

    private async Task ListenForPeernetAnnouncements(UdpClient udp, Guid nodeId, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var result = await udp.ReceiveAsync(cancellationToken);

                UdpFrame? frame;
                try
                {
                    frame = JsonSerializer.Deserialize<UdpFrame>(result.Buffer);
                }
                catch (JsonException)
                {
                    continue;
                }

                // Filter out frames sent out by this node on the same network range 
                // (eg. if listening on 2 interfaces on the same LAN)
                if (frame is null || frame.NodeId == nodeId)
                    continue;

                switch (frame.Protocol)
                {
                    case UdpProtocol.PeerDiscover:
                        {
                            var response = new UdpFrame { Protocol = UdpProtocol.PeerAnnounce, NodeId = nodeId, Address = AdvertisedAddress };
                            byte[] data = JsonSerializer.SerializeToUtf8Bytes(response);
                            await udp.SendAsync(data, result.RemoteEndPoint, cancellationToken);
                            break;
                        }
                    case UdpProtocol.PeerAnnounce:
                        {
                            // A pinned peer tells us where it listens; otherwise any of its addresses will do
                            var address = IPAddress.TryParse(frame.Address, out var advertised)
                                ? advertised
                                : result.RemoteEndPoint.Address;

                            if (_knownPeers.TryAdd(address, DateTime.UtcNow))
                            {
                                _logger.LogInformation(LogEvents.Network, "Discovered node {NodeId} at {Address}", frame.NodeId, address);

                                // Hand off without awaiting: a slow dial must not block the UDP listener
                                _ = _connector.ConnectAsync(address, frame.NodeId, cancellationToken);
                            }
                            break;
                        }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(LogEvents.Network, ex, "UDP listener error");
            }
        }
    }

    private string? AdvertisedAddress =>
        _listenAddress.Equals(IPAddress.Any) ? null : _listenAddress.ToString();

    private async Task BroadcastPeernetDiscovery(UdpClient udp, Guid nodeId)
    {
        var discoverFrame = JsonSerializer.SerializeToUtf8Bytes(
            new UdpFrame { Protocol = UdpProtocol.PeerDiscover, NodeId = nodeId });

        for (int broadcastRequest = 0; broadcastRequest < 5; broadcastRequest++)
        {
            foreach (var broadcast in GetBroadcastAddresses())
            {
                var destination = new IPEndPoint(broadcast, 5000);

                try
                {
                    await udp.SendAsync(discoverFrame, destination);
                    _logger.LogDebug(LogEvents.Network, "Discovery broadcast sent to {Destination}", destination);
                }
                catch (SocketException ex)
                {
                    _logger.LogWarning(LogEvents.Network, "Discovery broadcast to {Destination} failed: {Reason}", destination, ex.Message);
                }
            }

            await Task.Delay(1000);
        }
    }

    /// <summary>
    /// One broadcast per subnet: two interfaces on the same network share a broadcast address, so it
    /// is sent once. When pinned, only the subnet of the pinned interface is used.
    /// </summary>
    private IEnumerable<IPAddress> GetBroadcastAddresses()
    {
        return LocalInterfaces.GetIPv4Addresses()
            .Where(u => _listenAddress.Equals(IPAddress.Any) || u.Address.Equals(_listenAddress))
            .Where(u => u.PrefixLength is > 0 and < 31)
            .Select(u => LocalInterfaces.GetBroadcastAddress(u.Address, u.PrefixLength))
            .Distinct();
    }
}
