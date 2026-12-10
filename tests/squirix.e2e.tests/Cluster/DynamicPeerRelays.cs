using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.Networking;

namespace Squirix.E2ETests.Cluster;

/// <summary>Relays the private listeners of separate processes without inspecting or terminating TLS.</summary>
internal sealed class DynamicPeerRelays : IAsyncDisposable
{
    private readonly Dictionary<DynamicProcessNode, TcpPartitionProxy> _relays = [];

    public async ValueTask DisposeAsync()
    {
        var stops = new Task[_relays.Count];
        var index = 0;
        foreach (var proxy in _relays.Values)
            stops[index++] = proxy.DisposeAsync().AsTask();

        await Task.WhenAll(stops);
    }

    internal void Attach(DynamicProcessNode node, CancellationToken token)
    {
        var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, node.PeerPort), token);
        _relays.Add(node, proxy);
        node.PeerUri = new UriBuilder(node.PeerUri) { Host = "127.0.0.1", Port = proxy.ListenEndPoint.Port }.Uri;
    }

    internal async Task<RelayPartition> IsolateAsync(DynamicProcessNode? victim, int pid, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var cuts = new Task[_relays.Count];
        var index = 0;
        foreach (var (node, proxy) in _relays)
        {
            if (victim == null || node == victim)
            {
                cuts[index++] = proxy.PartitionAsync();
                continue;
            }

            var ownership = new ProcessPeerSockets(pid, proxy.ListenEndPoint.Port);
            cuts[index++] = proxy.PartitionClientsAsync(ownership.Owns);
        }

        await Task.WhenAll(cuts);
        return new RelayPartition(this);
    }

    internal sealed class RelayPartition : IAsyncDisposable
    {
        private readonly DynamicPeerRelays _owner;

        internal RelayPartition(DynamicPeerRelays owner)
        {
            _owner = owner;
        }

        public ValueTask DisposeAsync()
        {
            foreach (var proxy in _owner._relays.Values)
                proxy.Heal();

            return ValueTask.CompletedTask;
        }
    }

    private sealed class ProcessPeerSockets
    {
        private readonly string _root;
        private readonly int _relayPort;

        internal ProcessPeerSockets(int pid, int relayPort)
        {
            _root = "/proc/" + pid.ToString(CultureInfo.InvariantCulture);
            _relayPort = relayPort;
        }

        internal bool Owns(int clientPort)
        {
            var ipv4 = Path.Join(_root, "net", "tcp");
            if (FindInode(ipv4, clientPort, _relayPort) is { } inode && ContainsSocket(inode))
                return true;

            var ipv6 = Path.Join(_root, "net", "tcp6");
            return File.Exists(ipv6) && FindInode(ipv6, clientPort, _relayPort) is { } mapped && ContainsSocket(mapped);
        }

        private static string? FindInode(string table, int clientPort, int relayPort)
        {
            foreach (var line in File.ReadLines(table))
            {
                var fields = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (fields.Length > 9 && DecodePort(fields[1]) == clientPort && DecodePort(fields[2]) == relayPort)
                    return fields[9];
            }

            return null;
        }

        private static int DecodePort(string endpoint)
        {
            var separator = endpoint.AsSpan().LastIndexOf(':');
            return separator >= 0 && int.TryParse(endpoint.AsSpan(separator + 1), NumberStyles.HexNumber, CultureInfo.InvariantCulture, out var port)
                ? port
                : 0;
        }

        private bool ContainsSocket(string inode)
        {
            var target = "socket:[" + inode + "]";
            foreach (var descriptor in Directory.EnumerateFiles(Path.Join(_root, "fd")))
            {
                if (string.Equals(new FileInfo(descriptor).LinkTarget, target, StringComparison.Ordinal))
                    return true;
            }

            return false;
        }
    }
}
