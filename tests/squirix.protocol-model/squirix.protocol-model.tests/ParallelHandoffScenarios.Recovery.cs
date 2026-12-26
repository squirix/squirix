namespace Squirix.ProtocolModel.Tests;

internal static partial class ParallelHandoffScenarios
{
    private static class Recovery
    {
        internal static bool RetryAtTarget(ParallelHandoff m)
        {
            Require(m.Increment(0, 0, 42, 17) == 17);
            var b = Freeze(m, 2);
            Complete(m, Freeze(m, 0));
            m.Raft(1).Failover();
            var result = m.Increment(1, 0, 42, 17);
            var mismatch = m.Increment(1, 0, 42, 100);
            Complete(m, b);
            return result == 17 && mismatch == null && Value(m, 1, 0, 17);
        }

        internal static bool AtomicAcrossFence(ParallelHandoff m)
        {
            Require(m.Write(0, 1, 10) && m.Write(0, 0, 15));
            var delayed = m.Raft(0).Term;
            var a = Freeze(m, 0);
            var b = Freeze(m, 2);
            m.Raft(0).Failover();
            Require(m.Raft(0).Term > delayed);
            var applied = m.AtomicWrite(0, 1, 0, 30);
            var unaffected = Value(m, 0, 1, 10);
            Require(m.Write(0, 1, 31));
            Complete(m, a);
            Complete(m, b);
            return !applied && unaffected && Value(m, 1, 0, 15) && Value(m, 0, 1, 31);
        }

        internal static bool MaintenanceAcrossFence(ParallelHandoff m)
        {
            Require(m.Write(0, 0, 11) && m.Write(0, 1, 12));
            var move = Claim(m, 0);
            m.Transfers.Pin(move);
            var b = Freeze(m, 2);
            Require(m.Transfers.Freeze(move));
            m.Raft(0).Failover();
            var applied = m.Maintenance(0, 0, 1);
            Complete(m, move);
            Complete(m, b);
            return !applied && Value(m, 0, 1, 12) && Value(m, 1, 0, 11);
        }

        internal static bool StaleAfterCollection(ParallelHandoff m)
        {
            var old = Freeze(m, 0);
            var b = Freeze(m, 2);
            Complete(m, old);
            Require(m.Write(1, 0, 24) && m.Placement.Collect(old));
            m.Catalog.Failover();
            Require(m.Catalog.CaptureSnapshot(m.Catalog.Applied));
            var accepted = m.Placement.ReplayAfterCollection(old);
            Complete(m, b);
            return !accepted && m.Owner(0) == 1 && Value(m, 1, 0, 24);
        }

        internal static bool NeighboringActivation(ParallelHandoff m)
        {
            Require(m.Write(0, 0, 10) && m.Write(0, 2, 20));
            var a = Freeze(m, 0);
            var b = Freeze(m, 2);
            Require(m.Transfers.Seal(a) && m.Transfers.Decide(a, a) && m.Transfers.Prepare(a));
            Complete(m, b);
            Require(m.Write(1, 2, 21) && m.Write(1, 4, 41));
            Require(m.Transfers.Activate(a));
            m.Raft(1).Failover();
            return Value(m, 1, 0, 10) && Value(m, 1, 2, 21) && Value(m, 1, 4, 41);
        }

        internal static bool CompositeAppliedPrefix(ParallelHandoff m)
        {
            var group = m.Raft(0);
            Require(m.Write(0, 0, 10) && m.Write(0, 2, 20));
            var entry = group.Propose(() => m.ApplyWrite(0, 0, 11), static () => false, () => m.ApplyWrite(0, 2, 21));
            Require(group.Commit(entry) && group.ApplyOne(m.Broken(18)));
            var snapshotTooEarly = group.CaptureSnapshot(entry.Index);
            var readTooEarly = m.Read(0, 2) != null;
            group.Failover();
            return !snapshotTooEarly && !readTooEarly && group.CaptureSnapshot(entry.Index) &&
                group.Recognizes(entry, 0) && !group.Recognizes(entry, 1) && group.Recognizes(entry, 2) &&
                Value(m, 0, 0, 11) && Value(m, 0, 2, 21);
        }

        internal static bool RevocationAfterRelease(ParallelHandoff m)
        {
            var a = Freeze(m, 0);
            var b = Freeze(m, 2);
            Complete(m, a);
            Require(m.Write(1, 0, 40));
            var source = m.Raft(0);
            Require(source.CaptureSnapshot(source.Applied));
            source.Failover();
            var stayedClosed = m.Read(0, 0) == null && !m.Write(0, 0, 23);
            Complete(m, b);
            return stayedClosed && Value(m, 1, 0, 40) && m.Owner(2) == 1;
        }

        internal static bool MixedSnapshotChunks(ParallelHandoff m)
        {
            Require(m.Write(0, 0, 10));
            var a = Claim(m, 0);
            m.Transfers.Pin(a);
            Require(m.Write(0, 0, null) && m.Write(0, 0, 15));
            var b = Freeze(m, 2);
            Require(m.Transfers.Freeze(a));
            m.Raft(0).Failover();
            var wrongImage = m.Transfers.Seal(a, a.Image + 1);
            if (!wrongImage)
                Complete(m, a);

            Complete(m, b);
            return !wrongImage && Value(m, 1, 0, 15) && m.Owner(2) == 1;
        }

        internal static bool OldReadRound(ParallelHandoff m)
        {
            Require(m.Write(0, 0, 10));
            var earlier = m.BeginRead(0, 0);
            var earlierProof = m.Confirm(in earlier).GetValueOrDefault();
            Require(earlierProof.Request.Invocation == earlier.Invocation && earlierProof.CachedValue == 10);
            Require(m.Write(0, 0, 11));
            var fresh = m.BeginRead(0, 0);
            var inherited = m.Lookup(in fresh, in earlierProof);
            var freshProof = m.Confirm(in fresh).GetValueOrDefault();
            var before = m.Lookup(in fresh, in freshProof);
            Complete(m, Freeze(m, 0));
            Complete(m, Freeze(m, 2));
            Require(m.Write(1, 0, 12));
            m.Raft(0).Failover();
            m.Raft(1).Failover();
            return inherited == null && before?.Value == 11 && m.Lookup(in fresh, in earlierProof) == null && Value(m, 1, 0, 12);
        }

        internal static bool RetryAfterCollection(ParallelHandoff m)
        {
            _ = m.Increment(0, 0, 42, 17);
            Require(Value(m, 0, 0, 17) && m.Write(0, 0, null));
            Complete(m, Freeze(m, 0));
            Complete(m, Freeze(m, 2));
            m.Raft(1).Failover();
            var retained = m.Increment(1, 0, 42, 17);
            m.CollectOutcomes(42);
            m.Raft(1).Failover();
            var afterCollection = m.Increment(1, 0, 42, 17);
            return retained == 17 && afterCollection == null && Value(m, 1, 0, null);
        }

        internal static bool ExpiryAndElection(ParallelHandoff m)
        {
            Require(m.Write(0, 0, 10));
            var premature = m.Expire(0, 0, 50, 49, 51);
            Require(m.Expire(0, 0, 50, 50, 51) && Value(m, 0, 0, null));
            Complete(m, Freeze(m, 0));
            Complete(m, Freeze(m, 2));
            m.Raft(1).Failover();
            var resurrected = m.RestoreOldSnapshot(1, 0, 1, 10, true);
            var observed = m.Read(1, 0);
            Require(m.Write(1, 0, 11));
            return !premature && !resurrected && observed is { Value: null } && Value(m, 1, 0, 11);
        }

        internal static bool RecoverableSeal(ParallelHandoff m)
        {
            Require(m.Increment(0, 0, 42, 17) == 17);
            var a = Freeze(m, 0);
            var localOnly = m.Transfers.Seal(a, copyToQuorum: false);
            if (localOnly)
            {
                Require(m.Transfers.Decide(a, a));
                a.LoseStageOn(m.Raft(1).Leader);
                m.Raft(1).Failover();
                return m.Transfers.TryRecover(a);
            }

            Require(m.Transfers.Seal(a) && m.Transfers.Decide(a, a));
            var b = Freeze(m, 2);
            a.LoseStageOn(m.Raft(1).Leader);
            m.Raft(1).Failover();
            m.Catalog.Failover();
            Complete(m, a);
            Complete(m, b);
            return Value(m, 1, 0, 17) && m.Increment(1, 0, 42, 17) == 17 && m.Read(0, 0) == null;
        }
    }
}
