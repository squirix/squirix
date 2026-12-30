using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using Squirix.Server.Attributes;

namespace Squirix.Server.Node.Observability;

/// <summary>Metrics for the server-side internode client pool.</summary>
[Immutable]
internal sealed class ServerClientPoolMetrics
{
    private readonly Counter<long>? _disposalsTotalCtr;
    private readonly Lock _linkGate = new();
    private readonly Dictionary<string, Link> _links = new(4, StringComparer.Ordinal);

    internal ServerClientPoolMetrics(Meter? meter)
    {
        _disposalsTotalCtr = meter?.CreateCounter<long>("squirix_peer_pool_disposals_total");
        _ = meter?.CreateObservableCounter<long>("squirix_peer_request_bytes_total", ObserveLinks, "By", "Completed outbound request frames before TLS, excluding replies.");
    }

    internal void AddDisposal() => _disposalsTotalCtr?.Add(1);

    internal Action<long>? TrackPeer(string peer)
    {
        if (_disposalsTotalCtr == null)
            return null;

        lock (_linkGate)
        {
            if (!_links.TryGetValue(peer, out var link))
            {
                // Bound series cardinality even when peers repeatedly leave and rejoin under new identities.
                if (_links.Count >= 256)
                    return null;

                link = new Link();
                _links.Add(peer, link);
            }

            return link.Add;
        }
    }

    private Measurement<long>[] ObserveLinks()
    {
        lock (_linkGate)
        {
            var values = new Measurement<long>[_links.Count];
            var index = 0;
            foreach (var (peer, link) in _links)
                values[index++] = new Measurement<long>(link.Read(), new KeyValuePair<string, object?>("peer", peer));

            return values;
        }
    }

    private sealed class Link
    {
        private long _bytes;

        internal void Add(long bytes) => _ = Interlocked.Add(ref _bytes, bytes);

        internal long Read() => Volatile.Read(ref _bytes);
    }
}
