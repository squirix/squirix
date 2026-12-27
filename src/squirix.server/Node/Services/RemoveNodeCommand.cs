using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record RemoveNodeCommand(CatalogRemovalRequest Request, GenesisManifest Manifest) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public ClusterCommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        command = null;
        var refusal = state.PreviewRemoval(Request, Manifest, out _);
        if (refusal != CatalogRemovalRequest.Refusal.None)
            return Refuse(state, refusal);

        if (Retained(state) is { } result)
            return result;

        command = new CatalogLogCommand(
            CatalogLogCommand.RangeVersion,
            state.ClusterId,
            0,
            0,
            CatalogOperation.BeginRemoval,
            null,
            null,
            null,
            Removal: new CatalogRemovalIntent(state.Revision, Request));
        return null;
    }

    internal ClusterCommandResult Evaluate(CatalogCheckpoint state)
    {
        if (Retained(state) is { } result)
            return result;

        // A stale intent can advance the log without starting an evacuation.
        var refusal = state.Ranges?.Metadata.Removal == null && state.Membership?.IsRetired(Request.NodeId) != true
            ? CatalogRemovalRequest.Refusal.RevisionChanged
            : state.PreviewRemoval(Request, Manifest, out _);
        return Refuse(state, refusal);
    }

    private static ClusterCommandResult Progress(CatalogCheckpoint state, CatalogRemoval removal, ulong? retired)
    {
        var key = new OperationKey(state.ClusterId, ClusterOperationKind.NodeRemoval, removal.Request.OperationId, removal.Revision);
        var operation = OperationProjection.Removal(state, in key, removal, retired, out var status);
        return new ClusterCommandResult(operation) { RemovalStatus = status };
    }

    private static ClusterCommandResult Refuse(CatalogCheckpoint state, CatalogRemovalRequest.Refusal refusal)
    {
        var code = refusal switch
        {
            CatalogRemovalRequest.Refusal.InvalidIdentity => ClusterCommandCode.InvalidIdentity,
            CatalogRemovalRequest.Refusal.CatalogNotReady => ClusterCommandCode.CatalogNotReady,
            CatalogRemovalRequest.Refusal.PlacementBusy => ClusterCommandCode.PlacementBusy,
            CatalogRemovalRequest.Refusal.InsufficientDataCapacity => ClusterCommandCode.InsufficientDataCapacity,
            CatalogRemovalRequest.Refusal.NoMetadataReplacement => ClusterCommandCode.NoMetadataReplacement,
            CatalogRemovalRequest.Refusal.ConflictingOperation => ClusterCommandCode.OperationConflict,
            CatalogRemovalRequest.Refusal.RevisionChanged => ClusterCommandCode.RevisionChanged,
            _ => throw new ArgumentOutOfRangeException(nameof(refusal)),
        };
        return new ClusterCommandResult(code, state.ClusterId, state.Revision)
        {
            RemovalStatus = SquirixNodeRemovalStatus.Refused(refusal, state.Revision),
        };
    }

    private ClusterCommandResult? Retained(CatalogCheckpoint state)
    {
        if (state.Ranges?.Metadata.Removal is { } active && active.Request == Request)
            return Progress(state, active, null);

        foreach (var item in state.Membership!.Retirements)
        {
            if (item.Removal.Request == Request)
                return Progress(state, item.Removal, item.Revision);
        }

        return null;
    }
}
