using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>One peer contribution to the canonical topology fingerprint.</summary>
/// <param name="NodeId">Peer node identifier.</param>
/// <param name="ClientUri">Canonical client-facing origin URI.</param>
/// <param name="InterNodeUri">Effective internode origin URI (or internal-port derived URI).</param>
[Immutable]
internal readonly record struct FingerprintPeer(string NodeId, Uri ClientUri, Uri InterNodeUri);
