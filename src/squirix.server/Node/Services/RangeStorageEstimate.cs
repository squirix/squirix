using System;

namespace Squirix.Server.Node.Services;

/// <summary>Local logical key and resident value bytes plus encoded backing records. Excludes allocator and spare page overhead.</summary>
/// <param name="Group">Replica group identifier.</param>
/// <param name="Range">Range identifier.</param>
/// <param name="Entries">Estimated number of entries.</param>
/// <param name="ResidentBytes">Resident size in bytes.</param>
/// <param name="BackedBytes">Size of backed data in bytes.</param>
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeStorageEstimate(Guid Group, Guid Range, long Entries, long ResidentBytes, long BackedBytes)
{
    internal long Started { get; init; }

    /// <summary>Gets or initializes the host-wide upper bound on additions and removals during the sweep. This bound is shared by all rows.</summary>
    internal long MembershipChanges { get; init; }

    internal bool StableMembership => MembershipChanges == 0;

    internal bool EmptyProven => Entries == 0 && StableMembership;
}
