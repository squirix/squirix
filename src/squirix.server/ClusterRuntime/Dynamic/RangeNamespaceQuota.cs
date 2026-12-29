using System;
using System.IO;
using System.Runtime.InteropServices;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Immutable bootstrap allocation per namespace. Zero means no logical count limit.</summary>
/// <param name="Limit">Logical entry limit, or zero if unlimited.</param>
/// <param name="InitialGroups">Number of founding groups.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeNamespaceQuota(int Limit, int InitialGroups)
{
    internal static RangeNamespaceQuota From(GenesisManifest manifest) => new(manifest.NamespaceCapacity ?? 0, manifest.InitialGroups ?? manifest.DataReplicaCount);

    internal int Initial(Guid cluster, Guid group)
    {
        Validate();
        if (Limit == 0)
            return 0;

        for (var ordinal = 0; ordinal < InitialGroups; ordinal++)
        {
            if (RangeGroupAllocation.InitialGroupId(cluster, ordinal) == group)
                return (Limit / InitialGroups) + (ordinal < Limit % InitialGroups ? 1 : 0);
        }

        // A newly placed group starts empty, including after a split or a merge.
        return 0;
    }

    internal void Validate()
    {
        if (Limit < 0 || InitialGroups is < 1 or > 256)
            throw new InvalidDataException("Invalid namespace capacity or bootstrap group count.");
    }
}
