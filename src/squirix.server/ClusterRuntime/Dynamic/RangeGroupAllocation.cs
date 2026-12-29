using System;
using System.Buffers.Binary;
using System.Collections.Immutable;
using System.IO;
using System.Security.Cryptography;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Allocates repeatable catalog identities independently of the hosts selected for the replicas.</summary>
internal static class RangeGroupAllocation
{
    private const int MaximumGroups = 256;

    internal static CatalogGroupPlan CreateOnline(Guid clusterId, Guid operationId, string preferred, ImmutableArray<string> voters)
    {
        var ordered = OrderedVoters(voters);
        return operationId == Guid.Empty || !ordered.AsSpan().Contains(preferred)
            ? throw new InvalidDataException("Group creation requires an operation identity and a preferred voter.")
            : new CatalogGroupPlan(operationId, GroupId(clusterId, operationId), preferred, ordered);
    }

    internal static ImmutableArray<CatalogGroupPlan> CreatePlans(GenesisManifest manifest, int? initialCount = null)
    {
        var canonical = manifest.Canonicalize();
        var count = initialCount ?? canonical.DataReplicaCount;
        if (count is < 1 or > MaximumGroups)
            throw new InvalidDataException("Invalid initial data group count.");

        var names = ImmutableArray.CreateBuilder<string>(canonical.DataReplicaCount);
        foreach (var member in canonical.Members)
            names.Add(member.NodeId);

        var voters = OrderedVoters(names.MoveToImmutable());
        var plans = ImmutableArray.CreateBuilder<CatalogGroupPlan>(count);
        for (var ordinal = 0; ordinal < count; ordinal++)
        {
            var operation = InitialId(canonical.ClusterId, ordinal, 1);
            var group = GroupId(canonical.ClusterId, operation);
            plans.Add(new CatalogGroupPlan(operation, group, voters[ordinal % voters.Length], voters));
        }

        return plans.MoveToImmutable();
    }

    internal static Guid InitialGroupId(Guid clusterId, int ordinal) => GroupId(clusterId, InitialId(clusterId, ordinal, 1));

    internal static Guid InitialRangeId(Guid clusterId, int ordinal) => InitialId(clusterId, ordinal, 2);

    internal static Guid RemovalStepId(Guid operation, Guid group, bool metadata)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = group.TryWriteBytes(bytes, true, out _);
        const byte dataStep = 4;
        const byte metadataStep = 5;
        return Derive(operation, metadata ? metadataStep : dataStep, bytes);
    }

    private static Guid Derive(Guid cluster, byte purpose, ReadOnlySpan<byte> identity)
    {
        if (cluster == Guid.Empty)
            throw new InvalidDataException("Missing cluster identity.");

        // The input domain and network byte order are part of the range catalog contract.
        var domain = "squirix:range-group:v1"u8;
        Span<byte> input = stackalloc byte[domain.Length + 17 + identity.Length];
        domain.CopyTo(input);
        input[domain.Length] = purpose;
        _ = cluster.TryWriteBytes(input[(domain.Length + 1)..], true, out _);
        identity.CopyTo(input[(domain.Length + 17)..]);
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        _ = SHA256.HashData(input, digest);
        digest[6] = byte.CreateChecked((digest[6] & 15) | 0x80);
        digest[8] = byte.CreateChecked((digest[8] & 63) | 0x80);
        return new Guid(digest[..16], true);
    }

    private static Guid GroupId(Guid cluster, Guid operation)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = operation.TryWriteBytes(bytes, true, out _);
        return Derive(cluster, 3, bytes);
    }

    private static Guid InitialId(Guid cluster, int ordinal, byte purpose)
    {
        if (ordinal is < 0 or >= MaximumGroups)
            throw new InvalidDataException("Invalid initial group ordinal.");

        Span<byte> bytes = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32BigEndian(bytes, ordinal);
        return Derive(cluster, purpose, bytes);
    }

    private static ImmutableArray<string> OrderedVoters(ImmutableArray<string> voters)
    {
        if (voters.IsDefault || voters.Length is < 3 or > TopologyConstraints.MaxReplicaCount)
            throw new InvalidDataException("Invalid data voter count.");

        var ordered = voters.Sort(StringComparer.Ordinal);
        for (var i = 0; i < ordered.Length; i++)
        {
            if (string.IsNullOrWhiteSpace(ordered[i]) || (i > 0 && string.Equals(ordered[i - 1], ordered[i], StringComparison.Ordinal)))
                throw new InvalidDataException("Data voters must be distinct admitted nodes.");
        }

        return ordered;
    }
}
