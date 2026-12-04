using System;
using System.Collections.Generic;

namespace Squirix.Server;

/// <summary>Describes the candidate identity and seed endpoints for a node joining an existing dynamic cluster.</summary>
public sealed class SquirixServerJoinOptions
{
    /// <summary>Gets or sets seed node IDs and their HTTPS peer origins. Returning nodes use the durable catalog identities.</summary>
    public IReadOnlyList<SquirixServerPeerOptions> Seeds { get; set; } = [];

    /// <summary>Gets or sets the HTTPS peer origin that other nodes use to reach this candidate.</summary>
    public required Uri PeerAddress { get; set; }

    /// <summary>Gets or sets the native origin that clients use to reach this candidate.</summary>
    public required Uri NativeAddress { get; set; }

    /// <summary>Gets or sets the RESP origin that clients use to reach this candidate.</summary>
    public required Uri RespAddress { get; set; }

    internal SquirixServerJoinOptions Snapshot()
    {
        var seeds = new SquirixServerPeerOptions[Seeds.Count];
        for (var i = 0; i < seeds.Length; i++)
            seeds[i] = new SquirixServerPeerOptions { NodeId = Seeds[i].NodeId, Uri = Seeds[i].Uri };

        return new SquirixServerJoinOptions
        {
            Seeds = seeds,
            PeerAddress = PeerAddress,
            NativeAddress = NativeAddress,
            RespAddress = RespAddress,
        };
    }
}
