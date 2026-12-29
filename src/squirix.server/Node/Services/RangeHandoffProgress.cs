using System;
using System.IO;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Derives one idempotent next action from applied prefixes after any of the three leaders changes.</summary>
internal static class RangeHandoffProgress
{
    internal enum Action
    {
        /// <summary>Wait for the required evidence.</summary>
        Wait = 0,

        /// <summary>Freeze the source interval.</summary>
        Freeze = 1,

        /// <summary>Transfer the staged data.</summary>
        Copy = 2,

        /// <summary>Commit the catalog decision.</summary>
        Commit = 3,

        /// <summary>Install the sealed image at the destination.</summary>
        Activate = 4,

        /// <summary>Publish the ownership change.</summary>
        Publish = 5,

        /// <summary>Confirm that the target serves the published interval.</summary>
        ConfirmTarget = 6,

        /// <summary>Retire the old owner after publication.</summary>
        Retire = 7,

        /// <summary>Discard the aborted target image.</summary>
        AbortTarget = 8,

        /// <summary>Reopen the source after the abort.</summary>
        Reopen = 9,

        /// <summary>Release the completed reservation.</summary>
        Release = 10,

        /// <summary>No further work remains.</summary>
        Done = 11,
    }

    internal static RangeCatalogCommand CatalogStep(
        CatalogCheckpoint state,
        RangeTransferIdentity identity,
        RangeTransferRecord? source,
        RangeTransferRecord target,
        RangeTransferManifest? export)
    {
        var item = RangeHandoffProof.Find(state, identity) ?? ThrowHelper.Throw<RangeDecision>(new InvalidDataException("Missing catalog reservation."));
        return Next(state, identity, source, target, export) switch
        {
            Action.Commit => new RangeCatalogCommand(RangeCatalogAction.Commit, state.Revision, item.Change, source!.Position, target.Position, target.Digest),
            Action.Publish => new RangeCatalogCommand(RangeCatalogAction.Publish, state.Revision, item.Change, Decision: item.Decision, Applied: target.Position),
            Action.Release => new RangeCatalogCommand(RangeCatalogAction.Release, state.Revision, item.Change, Decision: item.Decision, Cleanup: source!.Position),
            _ => throw new InvalidDataException("Incompatible range participant proofs."),
        };
    }

    internal static Action Next(CatalogCheckpoint catalog, RangeTransferIdentity identity, RangeTransferRecord? source, RangeTransferRecord? target, RangeTransferManifest? export)
    {
        if (RangeHandoffProof.Find(catalog, identity) is not { } item)
            return Action.Wait;
        if (item.Released != 0)
            return Action.Done;
        var invalid = !Valid(source, identity.Parent.Owner) || !Valid(target, identity.Target) || (source != null && target != null && source.Freeze != target.Freeze &&
                                                                                                   !(item.Aborted && target.Step == RangeTransferStep.Abort &&
                                                                                                     target.Freeze == default));

        return (invalid, item.Aborted) switch
        {
            (true, _) => Action.Wait,
            (_, true) => AbortAction(target, source),
            _ => Continue(item, identity, source, target, export),
        };

        bool Valid(RangeTransferRecord? record, Guid group)
        {
            return record == null || (record.Group == group && record.Identity == identity && RangeHandoffProof.Matches(item, record, false));
        }
    }

    internal static RangeTransferRecord ParticipantStep(CatalogCheckpoint state, RangeTransferIdentity identity, RangeTransferRecord? source, RangeTransferRecord? target)
    {
        var item = RangeHandoffProof.Find(state, identity) ?? ThrowHelper.Throw<RangeDecision>(new InvalidDataException("Missing catalog reservation."));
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
                Position = default,
                Step = RangeTransferStep.Abort,
                Freeze = target?.Freeze ?? source?.Freeze ?? default,
                Decision = decision,
            },
            Action.Reopen => (source ?? empty) with
            {
                Position = default,
                Step = RangeTransferStep.ReleaseFence,
                Freeze = source?.Freeze ?? target!.Freeze,
                Decision = decision,
            },
            _ => throw new InvalidDataException("No participant transition is available."),
        };
    }

    private static Action AbortAction(RangeTransferRecord? target, RangeTransferRecord? source) => (target?.Step, source?.Step) switch
    {
        (RangeTransferStep.Abort, RangeTransferStep.ReleaseFence) => Action.Release,
        (RangeTransferStep.Abort, _) => Action.Reopen,
        _ => Action.AbortTarget,
    };

    private static Action AfterDecision(RangeDecision item, RangeTransferRecord? source, RangeTransferRecord? target)
    {
        return target?.Step switch
        {
            null => Action.Wait,
            _ when item.Barrier == null || item.Ready == null || target.Freeze != item.Barrier => Action.Wait,
            RangeTransferStep.Seal when item.Published == 0 => Action.Activate,
            RangeTransferStep.Activate when item.Published == 0 => Action.Publish,
            RangeTransferStep.Activate => Action.ConfirmTarget,
            RangeTransferStep.Publish when source != null => Action.Retire,
            _ => Action.Wait,
        };
    }

    private static Action BeforeDecision(RangeTransferIdentity identity, RangeTransferRecord source, RangeTransferRecord? target, RangeTransferManifest? export)
    {
        var sealedExport = target?.Step == RangeTransferStep.Seal && export != null && export.Identity == identity && export.Freeze == source.Position &&
                           target.Sequence == export.Count && string.Equals(target.Digest, export.Digest, StringComparison.Ordinal);
        return target?.Step switch
        {
            null or RangeTransferStep.Chunk => Action.Copy,
            _ when sealedExport => Action.Commit,
            _ => Action.Wait,
        };
    }

    private static Action Continue(RangeDecision item, RangeTransferIdentity identity, RangeTransferRecord? source, RangeTransferRecord? target, RangeTransferManifest? export)
    {
        return source?.Step switch
        {
            null when item.Decision == 0 && target == null => Action.Freeze,
            null when item.Decision == 0 => Action.Wait,
            RangeTransferStep.Retire when target?.Step == RangeTransferStep.Publish => Action.Release,
            RangeTransferStep.Freeze when item.Decision == 0 => BeforeDecision(identity, source, target, export),
            null or RangeTransferStep.Freeze => AfterDecision(item, source, target),
            _ => Action.Wait,
        };
    }
}
