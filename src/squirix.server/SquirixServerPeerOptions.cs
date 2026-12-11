using System;
using System.Collections.Generic;

namespace Squirix.Server;

/// <summary>Describes a Squirix cluster peer for a native Squirix node.</summary>
public sealed class SquirixServerPeerOptions
{
    /// <summary>Gets or sets the peer node identifier.</summary>
    public required string NodeId { get; set; }

    /// <summary>Gets or sets the peer server URI.</summary>
    public required Uri Uri { get; set; }

    internal static SquirixServerPeerOptions[] Copy(IReadOnlyList<SquirixServerPeerOptions> source)
    {
        var peers = new SquirixServerPeerOptions[source.Count];
        for (var i = 0; i < peers.Length; i++)
            peers[i] = new SquirixServerPeerOptions { NodeId = source[i].NodeId, Uri = source[i].Uri };

        return peers;
    }
}
