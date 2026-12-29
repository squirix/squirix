using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Applied data-group barrier attesting to local dependencies at one catalog cut.</summary>
/// <param name="Cluster">Cluster identity.</param>
/// <param name="Group">Retiring group.</param>
/// <param name="Revision">Catalog revision covered by the barrier.</param>
/// <param name="Configuration">Group configuration revision.</param>
/// <param name="BarrierIndex">Applied barrier index.</param>
/// <param name="BarrierTerm">Applied barrier term.</param>
/// <param name="Pending">Outstanding dependency count.</param>
/// <param name="RetainedProofs">Retained proof count.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeGroupLifecycleProof(
    Guid Cluster,
    Guid Group,
    ulong Revision,
    ulong Configuration,
    ulong BarrierIndex,
    ulong BarrierTerm,
    int Pending,
    int RetainedProofs);
