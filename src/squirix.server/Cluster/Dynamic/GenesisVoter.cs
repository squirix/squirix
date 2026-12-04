using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Persistent identity and independently advertised addresses of a metadata voter.</summary>
/// <param name="NodeId">The identifier bound to the peer authentication identity.</param>
/// <param name="Incarnation">The durable disk incarnation.</param>
/// <param name="PeerAddress">The authenticated peer-channel origin.</param>
/// <param name="NativeAddress">The client-facing native origin.</param>
/// <param name="RespAddress">The client-facing RESP origin.</param>
[Immutable]
internal sealed record GenesisVoter(string NodeId, Guid Incarnation, Uri PeerAddress, Uri NativeAddress, Uri RespAddress);
