using System.Diagnostics;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster;

namespace Squirix.Server.Networking.Scurry;

/// <summary>Optional, payload-free timestamps from one native RPC. Zero denotes a stage not reached.</summary>
[Mutable]
internal sealed class PeerExchangeTiming
{
    internal PeerExchangeTiming(string peer, PeerOperation operation)
    {
        Peer = peer;
        Operation = operation;
    }

    internal string Peer { get; }
    internal PeerOperation Operation { get; }
    internal long Started { get; } = Stopwatch.GetTimestamp();
    internal long Dial { get; set; }
    internal long Tls { get; set; }
    internal long Ready { get; set; }
    internal long Write { get; set; }
    internal long Read { get; set; }
    internal long Finished { get; private set; }
    internal bool Replied { get; set; }
    internal bool CallerCancelled { get; private set; }

    internal void Finish(bool cancelled)
    {
        Finished = Stopwatch.GetTimestamp();
        CallerCancelled = cancelled;
    }
}
