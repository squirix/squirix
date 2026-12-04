using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Persistent identity and independently advertised addresses of a cluster member.</summary>
/// <param name="NodeId">The identifier bound to the peer authentication identity.</param>
/// <param name="Incarnation">The durable disk incarnation.</param>
/// <param name="PeerAddress">The authenticated peer-channel origin.</param>
/// <param name="NativeAddress">The client-facing native origin.</param>
/// <param name="RespAddress">The client-facing RESP origin.</param>
[Immutable]
internal sealed record CatalogNodeIdentity(string NodeId, Guid Incarnation, Uri PeerAddress, Uri NativeAddress, Uri RespAddress)
{
    private const int MaximumIdLength = 128;
    private const int MaximumAddressLength = 2048;

    internal void ValidateAddresses(HashSet<(string Host, int Port)> addresses)
    {
        if (!TryAddAddresses(addresses))
            throw new InvalidDataException("Catalog members must have valid identities and distinct, supported origin addresses.");
    }

    internal bool TryAddAddresses(HashSet<(string Host, int Port)> addresses) =>
        IsValidNodeId(NodeId) && Incarnation != Guid.Empty &&
        TryAddAddress(PeerAddress, Uri.UriSchemeHttps, null, addresses) &&
        TryAddAddress(NativeAddress, "tcp", Uri.UriSchemeHttps, addresses) &&
        TryAddAddress(RespAddress, "redis", "rediss", addresses);

    private static bool TryAddAddress(Uri? address, string scheme, string? alternate, HashSet<(string Host, int Port)> addresses) =>
        address is { IsAbsoluteUri: true, Port: > 0 } &&
        address.AbsoluteUri.Length <= MaximumAddressLength &&
        !string.IsNullOrWhiteSpace(address.Host) &&
        string.Equals(address.AbsolutePath, "/", StringComparison.Ordinal) &&
        string.IsNullOrEmpty(address.UserInfo) &&
        string.IsNullOrEmpty(address.Query) &&
        string.IsNullOrEmpty(address.Fragment) &&
        (string.Equals(address.Scheme, scheme, StringComparison.Ordinal) || string.Equals(address.Scheme, alternate, StringComparison.Ordinal)) &&
        addresses.Add((address.IdnHost.ToUpperInvariant(), address.Port));

    private static bool IsValidNodeId(string? id)
    {
        if (string.IsNullOrWhiteSpace(id) || id.Length > MaximumIdLength || !RedisHashSlot.IsWellFormedUtf16(id))
            return false;

        foreach (var character in id)
        {
            if (char.IsControl(character))
                return false;
        }

        return true;
    }
}
