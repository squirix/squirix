using System;
using System.IO;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Request to admit one persistent peer identity into a known cluster.</summary>
/// <param name="ClusterId">The target cluster.</param>
/// <param name="OperationId">The request identity preserved across retries.</param>
/// <param name="ProtocolVersion">The protocol understood by the joiner.</param>
/// <param name="Node">The new node's persistent identity and advertised endpoints.</param>
/// <param name="KnownRevision">The newest checkpoint the caller has already installed.</param>
[Immutable]
internal sealed record CatalogJoinRequest(Guid ClusterId, Guid OperationId, int ProtocolVersion, CatalogNodeIdentity Node, ulong KnownRevision = 0)
{
    private const int RangeProtocol = 2;

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal string? Agreement { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal int ExpectedReplicaCount { get; init; }

    internal static CatalogJoinRequest ForRange(Guid cluster, Guid operation, CatalogNodeIdentity node, int replicaCount) =>
        new(cluster, operation, RangeProtocol, node)
        {
            Agreement = Convert.ToHexString(GetAgreement(cluster)),
            ExpectedReplicaCount = replicaCount,
        };

    /// <summary>The volume and peer contract describe interoperable formats, independently of the product release.</summary>
    /// <param name="cluster">The cluster identifier.</param>
    /// <returns>The encoded membership agreement.</returns>
    /// <exception cref="InvalidDataException">The cluster identifier is empty.</exception>
    internal static byte[] GetAgreement(Guid cluster) =>
        cluster == Guid.Empty
            ? throw new InvalidDataException("A range cluster requires a cluster UUID.")
            : [.. "SQR3"u8, 1, 1, 1, 1, 3, 3, 3, 3, RangeProtocol, .. cluster.ToByteArray(true)];

    internal bool Matches(Guid cluster, bool rangeFormat, int replicaCount) =>
        cluster != Guid.Empty && ClusterId == cluster && (rangeFormat
            ? ProtocolVersion == RangeProtocol && replicaCount is 3 or 4 or 5 && ExpectedReplicaCount == replicaCount &&
              string.Equals(Agreement, Convert.ToHexString(GetAgreement(cluster)), StringComparison.Ordinal)
            : ProtocolVersion == CatalogMembership.AdmissionVersion && Agreement == null && ExpectedReplicaCount == 0);
}
