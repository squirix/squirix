using System;
using Squirix.Attributes;

namespace Squirix.Networking.Scurry;

[Immutable]
internal sealed class ClientPeer
{
    internal required string NodeId { get; init; }

    internal required Uri Uri { get; init; }
}
