using System;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record RemoveNodeCommand(CatalogRemovalRequest Request, GenesisManifest Manifest) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public CommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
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

    internal CommandResult Evaluate(CatalogCheckpoint state)
    {
        if (Retained(state) is { } result)
            return result;

        // A stale intent can advance the log without starting an evacuation.
        var refusal = state.Ranges?.Metadata.Removal == null && state.Membership?.IsRetired(Request.NodeId) != true
            ? CatalogRemovalRequest.Refusal.RevisionChanged
            : state.PreviewRemoval(Request, Manifest, out _);
        return Refuse(state, refusal);
    }

    private static CommandResult Progress(CatalogCheckpoint state, CatalogRemoval removal, ulong? retired)
    {
        var key = new OperationKey(state.ClusterId, OperationKind.NodeRemoval, removal.Request.OperationId, removal.Revision);
        var operation = OperationProjection.Removal(state, in key, removal, retired, out var status);
        return new CommandResult(operation) { RemovalStatus = status };
    }

    private static CommandResult Refuse(CatalogCheckpoint state, CatalogRemovalRequest.Refusal refusal)
    {
        var code = refusal switch
        {
            CatalogRemovalRequest.Refusal.InvalidIdentity => CommandCode.InvalidIdentity,
            CatalogRemovalRequest.Refusal.CatalogNotReady => CommandCode.CatalogNotReady,
            CatalogRemovalRequest.Refusal.PlacementBusy => CommandCode.PlacementBusy,
            CatalogRemovalRequest.Refusal.InsufficientDataCapacity => CommandCode.InsufficientDataCapacity,
            CatalogRemovalRequest.Refusal.NoMetadataReplacement => CommandCode.NoMetadataReplacement,
            CatalogRemovalRequest.Refusal.ConflictingOperation => CommandCode.OperationConflict,
            CatalogRemovalRequest.Refusal.RevisionChanged => CommandCode.RevisionChanged,
            _ => throw new ArgumentOutOfRangeException(nameof(refusal)),
        };
        return new CommandResult(code, state.ClusterId, state.Revision)
        {
            RemovalStatus = SquirixNodeRemovalStatus.Refused(refusal, state.Revision),
        };
    }

    private CommandResult? Retained(CatalogCheckpoint state)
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
