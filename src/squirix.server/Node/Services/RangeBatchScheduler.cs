using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>One metadata tenure. A permit covers one bounded step, never a lock held across participant RPCs.</summary>
internal sealed class RangeBatchScheduler
{
    private readonly Lock _gate = new();
    private readonly CatalogHandoffThrottle _throttle;
    private readonly List<Lease> _active = [];
    private int _cursor;
    private int _fairCursor;
    private int _preferred;
    private bool _rotate;
    private bool _pressured;

    internal RangeBatchScheduler(TimeProvider clock, int maximum = 1)
    {
        if (maximum is not (0 or 1 or 2 or 4))
            throw new ArgumentOutOfRangeException(nameof(maximum));

        _throttle = new CatalogHandoffThrottle(maximum, clock);
        _throttle.Observe(false, HandoffPressure.None);
    }

    internal bool CanStart => _throttle.CanStart;

    internal enum Phase
    {
        Decided,
        Frozen,
        Continuation,
        Fresh,
    }

    internal static Phase Classify(ulong? decisionIndex, bool continuation) => decisionIndex switch
    {
        > 0 => Phase.Decided,
        0 => Phase.Frozen,
        _ => continuation ? Phase.Continuation : Phase.Fresh,
    };

    internal readonly record struct Work(RangeTransferIdentity Identity, Phase Phase);

    internal void Observe(bool progress, HandoffPressure pressure)
    {
        lock (_gate)
        {
            _throttle.Observe(progress, pressure);
            _pressured = pressure != HandoffPressure.None;
            _rotate |= !progress && (pressure & HandoffPressure.Quorum) != 0;
        }
    }

    internal bool TryAcquire(CatalogCheckpoint catalog, IReadOnlyList<Work> candidates, string localNode,
        [NotNullWhen(true)] out Lease? lease)
    {
        lock (_gate)
        {
            lease = null;
            if (catalog.Ranges is not { } ranges || catalog.Groups == null ||
                _active.Count >= (_pressured ? 1 : Math.Min(ranges.Metadata.Policy.Concurrency, _throttle.DrainLimit)))
                return false;

            // Prefer durable work, but periodically rotate over all eligible proposals, even after successful steps.
            bool fair = _rotate || _preferred >= 3;
            int start = _preferred >= 3 ? _fairCursor : _cursor;
            int best = -1;
            for (int offset = 0; offset < candidates.Count; offset++)
            {
                int i = (start + offset) % candidates.Count;
                var work = candidates[i];
                if (!fair && best >= 0 && work.Phase >= candidates[best].Phase)
                    continue;

                if (!Eligible(catalog, ranges, work))
                    continue;

                best = i;
                if (fair || work.Phase == Phase.Decided)
                    break;
            }

            if (best < 0)
                return false;

            var selected = candidates[best];
            var source = catalog.Groups.FindPlacement(selected.Identity.Parent.Owner)!;
            var target = catalog.Groups.FindPlacement(selected.Identity.Target)!;
            bool shared = source.EffectiveVoters.AsSpan().Contains(localNode) && target.EffectiveVoters.AsSpan().Contains(localNode);
            lease = new Lease(this, selected, _throttle, shared, _pressured);
            _active.Add(lease);
            _preferred = fair ? 0 : _preferred + 1;
            _cursor = (best + 1) % candidates.Count;
            if (fair)
                _fairCursor = _cursor;
            _rotate = false;
            return true;
        }
    }

    private bool Eligible(CatalogCheckpoint catalog, RangeCatalogState ranges, Work work)
    {
        var id = work.Identity;
        if (id.Cluster != catalog.ClusterId || !id.IsValid() || id.Start != id.Parent.Start || id.End != id.Parent.End ||
            !Ready(id.Parent.Owner, id.SourceConfiguration) || !Ready(id.Target, id.TargetConfiguration))
            return false;

        foreach (var active in _active)
        {
            var other = active.Work.Identity;
            if (id.Attempt == other.Attempt || id.Parent.Id == other.Parent.Id || id.Overlaps(other))
                return false;
        }

        // At most four permits globally, so even complete voter overlap respects the per-voter cap of four.
        if (work.Phase is Phase.Decided or Phase.Frozen)
            return RangeHandoffProof.Find(catalog, id) is { Released: 0 } decision &&
                (decision.Decision != 0) == (work.Phase == Phase.Decided);

        if (_pressured || !_throttle.CanStart || ranges.Metadata.Policy is { Paused: true } or { ObserveOnly: true } ||
            (work.Phase != Phase.Fresh && work.Phase != Phase.Continuation) ||
            (work.Phase == Phase.Fresh) != (id.After == null) ||
            !ranges.Routes.AsSpan().Contains(id.Parent) || RangeGroupLifecycle.IsDraining(catalog, id.Target) ||
            ranges.Metadata.Budget is not { } budget)
            return false;

        var proposed = new RangeChange(id.Plan, id.Attempt, id.SourceConfiguration, id.TargetConfiguration,
            [id.Parent], [id.Parent with { Owner = id.Target }]) { After = id.After, Through = id.Through };
        if (!RangeBatchLedger.CanContinue(ranges.Metadata, proposed))
            return false;

        int reserved = 0;
        foreach (var item in ranges.Metadata.Decisions)
        {
            if (item.Change.Attempt == id.Attempt)
                return false;
            if (item.Released != 0)
                continue;
            foreach (var parent in item.Change.Parents)
            {
                if (parent.Id == id.Parent.Id)
                    return false;
            }

            if (item.Change.IsTransfer)
                reserved++;
        }

        Span<(Guid Source, Guid Target)> pending = stackalloc (Guid, Guid)[5];
        pending[0] = (id.Parent.Owner, id.Target);
        int count = 1;
        foreach (var active in _active)
        {
            var other = active.Work.Identity;
            if (active.Work.Phase is Phase.Fresh or Phase.Continuation &&
                RangeHandoffProof.Find(catalog, other) == null)
            {
                pending[count++] = (other.Parent.Owner, other.Target);
                reserved++;
            }
        }

        return reserved < Math.Min(_throttle.Limit, ranges.Metadata.Policy.Concurrency) &&
            budget.AllowsTransfers(catalog, pending[..count]);

        bool Ready(Guid group, ulong configuration) =>
            catalog.Groups!.FindPlacement(group) is { Proof: { } proof, Learner: not { Promotion: null } } placement &&
            !RangeGroupLifecycle.IsRetired(catalog, group) &&
            (placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex) == configuration;
    }

    internal sealed class Lease : IDisposable
    {
        private readonly RangeBatchScheduler _owner;

        internal Lease(RangeBatchScheduler owner, Work work, CatalogHandoffThrottle throttle, bool shared, bool pressured)
        {
            _owner = owner;
            Work = work;
            KeyBudget = throttle.KeyBudget;
            ByteBudget = throttle.ByteBudget;
            ReadAhead = pressured ? 1 : throttle.ReadAhead;
            AllowPrecopy = throttle.CanPrecopy;
            MayReuseLocal = shared;
        }

        internal Work Work { get; }

        internal int KeyBudget { get; }

        internal int ByteBudget { get; }

        internal int ReadAhead { get; }

        internal bool AllowPrecopy { get; }

        // An optimization hint only. The local image must still pass the exact transfer manifest check.
        internal bool MayReuseLocal { get; }

        public void Dispose()
        {
            lock (_owner._gate)
                _ = _owner._active.Remove(this);
        }
    }
}
