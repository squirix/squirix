using System;
using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Derives repeatable initial groups from the disk-bound metadata manifest.</summary>
internal static class CatalogInitialPlacement
{
    internal static ImmutableArray<CatalogGroupPlan> CreatePlans(GenesisManifest manifest)
    {
        var voters = ImmutableArray.CreateBuilder<string>(manifest.DataReplicaCount);
        foreach (var voter in manifest.Members)
            voters.Add(voter.NodeId);

        var members = voters.MoveToImmutable();
        var groups = ImmutableArray.CreateBuilder<CatalogGroupPlan>(members.Length);
        foreach (var member in members)
            groups.Add(CreatePlan(manifest.ClusterId, member, members));

        return groups.MoveToImmutable();
    }

    internal static CatalogGroupPlan CreatePlan(Guid clusterId, string preferred, ImmutableArray<string> members)
    {
        var (groupId, operationId) = Ids(clusterId, preferred);
        return new CatalogGroupPlan(operationId, groupId, preferred, members);
    }

    internal static Guid GroupIdFor(Guid clusterId, string preferred) => Ids(clusterId, preferred).GroupId;

    private static (Guid GroupId, Guid OperationId) Ids(Guid clusterId, string member)
    {
        Span<byte> cluster = stackalloc byte[16];
        _ = clusterId.TryWriteBytes(cluster, true, out _);
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        hash.AppendData("squirix:initial-data-group:v1"u8);
        hash.AppendData(cluster);
        hash.AppendData(Encoding.UTF8.GetBytes(member));
        _ = hash.GetHashAndReset(digest);
        return (AsUuid(digest[..16]), AsUuid(digest[16..]));
    }

    private static Guid AsUuid(Span<byte> bytes)
    {
        bytes[6] = byte.CreateChecked((bytes[6] & 15) | 0x80);
        bytes[8] = byte.CreateChecked((bytes[8] & 63) | 0x80);
        return new Guid(bytes, true);
    }
}
