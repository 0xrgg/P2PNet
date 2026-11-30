using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Console;
using PeerNet.Host.Logging;
using PeerNet.Node;
using PeerNet.Node.Transport;
using System.Net;

internal class Program
{
    private static async Task<int> Main(string[] args)
    {
        try
        {
            await RunAsync(args);
            return 0;
        }
        catch (NetworkConfigurationException ex)
        {
            // A user mistake, e.g. an unknown --interface: the message lists what to use, no stack trace needed
            Console.Error.WriteLine(ex.Message);
            return 1;
        }
    }

    private static async Task RunAsync(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);

        // Short forms for the command line, e.g. "--interface Ethernet" or "-i eth0".
        // Added last so they override appsettings.json.
        builder.Configuration.AddCommandLine(args, new Dictionary<string, string>
        {
            ["--interface"] = "Network:Interface",
            ["-i"] = "Network:Interface",
            ["--listen-address"] = "Network:ListenAddress",
        });

        // Levels per namespace come from appsettings.json ("PeerNet": "Debug" etc.)
        builder.Logging.ClearProviders();
        builder.Logging.AddConsole(o => o.FormatterName = PeerNetConsoleFormatter.FormatterName);
        builder.Logging.AddConsoleFormatter<PeerNetConsoleFormatter, ConsoleFormatterOptions>();

        var replicationFactor = builder.Configuration.GetValue<int?>("Attestation:ReplicationFactor");
        var listenAddress = ParseListenAddress(builder.Configuration["Network:ListenAddress"]);
        var networkInterface = builder.Configuration["Network:Interface"];

        builder.Services.AddPeerNet(o =>
        {
            if (replicationFactor is int r)
                o.ReplicationFactor = r;
        },
        n =>
        {
            n.ListenAddress = listenAddress;
            n.Interface = networkInterface;
        });

        using var host = builder.Build();

        await host.RunAsync();
    }

    // Empty or missing means listen on every interface
    private static IPAddress? ParseListenAddress(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return null;

        return IPAddress.TryParse(value, out var address)
            ? address
            : throw new NetworkConfigurationException($"Network:ListenAddress '{value}' is not a valid IP address");
    }
}
