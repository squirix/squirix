using System;
using System.IO;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Derives one idempotent next action from applied prefixes after any of the three leaders changes.</summary>
internal static class RangeHandoffProgress
{
    internal enum Action
    {
        Wait,
        Freeze,
        Copy,
        Commit,
        Activate,
        Publish,
        ConfirmTarget,
        Retire,
        AbortTarget,
        Reopen,
        Release,
        Done,
    }

    internal static Action Next(CatalogCheckpoint catalog, RangeTransferIdentity identity,
        RangeTransferRecord? source, RangeTransferRecord? target, RangeTransferManifest? export)
    {
        if (RangeHandoffProof.Find(catalog, identity) is not { } item)
            return Action.Wait;
        if (item.Released != 0)
            return Action.Done;
        if (!Valid(source, identity.Parent.Owner) || !Valid(target, identity.Target) ||
            (source != null && target != null && source.Freeze != target.Freeze &&
             !(item.Aborted && target.Step == RangeTransferStep.Abort && target.Freeze == default)))
            return Action.Wait;

        if (item.Aborted)
        {
            if (target is not { Step: RangeTransferStep.Abort })
                return Action.AbortTarget;
            return source?.Step == RangeTransferStep.ReleaseFence ? Action.Release : Action.Reopen;
        }

        if (source == null && item.Decision == 0)
            return target == null ? Action.Freeze : Action.Wait;
        if (source?.Step == RangeTransferStep.Retire)
            return target?.Step == RangeTransferStep.Publish ? Action.Release : Action.Wait;
        if (source != null && source.Step != RangeTransferStep.Freeze)
            return Action.Wait;

        if (item.Decision == 0)
        {
            if (target == null || target.Step == RangeTransferStep.Chunk)
                return Action.Copy;
            return target.Step == RangeTransferStep.Seal && export != null &&
                export.Identity == identity && export.Freeze == source!.Position &&
                target.Sequence == export.Count && target.Digest == export.Digest
                ? Action.Commit : Action.Wait;
        }

        if (target == null || item.Barrier == null || item.Ready == null || target.Freeze != item.Barrier)
            return Action.Wait;
        return target.Step switch
        {
            RangeTransferStep.Seal when item.Published == 0 => Action.Activate,
            RangeTransferStep.Activate when item.Published == 0 => Action.Publish,
            RangeTransferStep.Activate => Action.ConfirmTarget,
            RangeTransferStep.Publish when source != null => Action.Retire,
            _ => Action.Wait,
        };

        bool Valid(RangeTransferRecord? record, Guid group) => record == null ||
            (record.Group == group && record.Identity == identity && RangeHandoffProof.Matches(item, record, false));
    }

    internal static RangeCatalogCommand CatalogStep(CatalogCheckpoint state, RangeTransferIdentity identity,
        RangeTransferRecord? source, RangeTransferRecord target, RangeTransferManifest? export)
    {
        var item = RangeHandoffProof.Find(state, identity) ?? throw new InvalidDataException("Missing catalog reservation.");
        return Next(state, identity, source, target, export) switch
        {
            Action.Commit => new(RangeCatalogAction.Commit, state.Revision, item.Change, source!.Position, target.Position, target.Digest),
            Action.Publish => new(RangeCatalogAction.Publish, state.Revision, item.Change, Decision: item.Decision, Applied: target.Position),
            Action.Release => new(RangeCatalogAction.Release, state.Revision, item.Change, Decision: item.Decision, Cleanup: source!.Position),
            _ => throw new InvalidDataException("Incompatible range participant proofs."),
        };
    }

    internal static RangeTransferRecord ParticipantStep(CatalogCheckpoint state, RangeTransferIdentity identity,
        RangeTransferRecord? source, RangeTransferRecord? target)
    {
        var item = RangeHandoffProof.Find(state, identity) ?? throw new InvalidDataException("Missing catalog reservation.");
        var decision = new HandoffLogPosition(item.Decision, item.DecisionTerm);
        var publication = new HandoffLogPosition(item.Published, item.PublicationTerm);
        var empty = new RangeTransferRecord(identity, default, RangeTransferStep.Freeze, default, 0, ReplicaTargetStageDigest.Empty);
        return Next(state, identity, source, target, null) switch
        {
            Action.Freeze => empty,
            Action.Activate => target! with { Position = default, Step = RangeTransferStep.Activate, Decision = decision },
            Action.ConfirmTarget => target! with { Position = default, Step = RangeTransferStep.Publish, Publication = publication },
            Action.Retire => source! with { Position = default, Step = RangeTransferStep.Retire, Seal = item.Ready, Decision = decision, Publication = publication },
            Action.AbortTarget => (target ?? empty) with
            {
                Position = default, Step = RangeTransferStep.Abort, Freeze = target?.Freeze ?? source?.Freeze ?? default, Decision = decision,
            },
            Action.Reopen => (source ?? empty) with
            {
                Position = default, Step = RangeTransferStep.ReleaseFence, Freeze = source?.Freeze ?? target!.Freeze, Decision = decision,
            },
            _ => throw new InvalidDataException("No participant transition is available."),
        };
    }
}
