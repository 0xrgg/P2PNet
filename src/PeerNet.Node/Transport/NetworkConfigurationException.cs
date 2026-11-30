namespace PeerNet.Node.Transport;

/// <summary>
/// The configured interface or listen address can't be used. The message is written for the user,
/// so the host reports it without a stack trace.
/// </summary>
public sealed class NetworkConfigurationException(string message) : Exception(message);
