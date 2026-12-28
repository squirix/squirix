using System;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Binds the operator request to the exact catalog snapshot used for admission.</summary>
/// <param name="ExpectedRevision">Committed state before admission.</param>
/// <param name="Request">Identity of the volume being evacuated.</param>
internal sealed record CatalogRemovalIntent(ulong ExpectedRevision, CatalogRemovalRequest Request)
{
    internal CatalogCheckpoint Apply(CatalogCheckpoint state, GenesisManifest manifest, ulong index)
    {
        if (state.Membership?.IsRetired(Request.NodeId) != false || state.Revision != ExpectedRevision || index <= ExpectedRevision || state.Ranges is not { Revision: > 0, Metadata.Removal: null } ranges)
            return state;

        if (state.PreviewRemoval(Request, manifest, out var steps) != CatalogRemovalRequest.Refusal.None)
            return state;

        var removal = new CatalogRemoval(Request, index, steps);
        var next = state with { Revision = index, Ranges = ranges with { Metadata = ranges.Metadata with { Removal = removal } } };
        next.Validate();
        return next;
    }

    internal CatalogCheckpoint Finish(CatalogCheckpoint state, ulong index)
    {
        if (state.Revision != ExpectedRevision || index <= ExpectedRevision || state.Ranges is not { Metadata.Removal: { } removal } ranges ||
            removal.Request != Request || !removal.CanFinish(state))
            return state;

        var next = state with
        {
            Revision = index,
            Membership = state.Membership!.Retire(removal, index),
            Ranges = ranges with { Metadata = ranges.Metadata with { Removal = null } },
        };
        next.Validate();
        return next;
    }

    internal bool IsValid(Guid clusterId) => ExpectedRevision != 0 && Request != null && Request.ClusterId == clusterId && Request.OperationId != Guid.Empty &&
                                             Request.Incarnation != Guid.Empty && CatalogNodeIdentity.IsValidNodeId(Request.NodeId);
}
