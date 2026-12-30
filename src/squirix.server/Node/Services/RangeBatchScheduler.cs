using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>One metadata tenure. A permit covers one bounded step, never a lock held across participant RPCs.</summary>
internal sealed class RangeBatchScheduler
{
    private readonly List<Lease> _active = [];
    private readonly Lock _gate = new();
    private readonly CatalogHandoffThrottle _throttle;
    private int _cursor;
    private int _fairCursor;
    private int _preferred;
    private bool _pressured;
    private bool _rotate;

    internal RangeBatchScheduler(TimeProvider clock, int maximum = 1)
    {
        if (maximum is not (0 or 1 or 2 or 4))
            throw new ArgumentOutOfRangeException(nameof(maximum));

        _throttle = new CatalogHandoffThrottle(maximum, clock);
        _throttle.Observe(false, HandoffPressure.None);
    }

    internal enum Phase
    {
        /// <summary>The catalog has recorded its decision.</summary>
        Decided = 0,

        /// <summary>The source fence is in place.</summary>
        Frozen = 1,

        /// <summary>Resume the existing interval transfer.</summary>
        Continuation = 2,

        /// <summary>Start a new interval transfer.</summary>
        Fresh = 3,
    }

    internal bool CanStart => _throttle.CanStart;

    internal (int Keys, int Bytes) SplitBudget => _pressured
        ? (CatalogHandoffThrottle.MinimumKeys, CatalogHandoffThrottle.MinimumBytes)
        : (_throttle.KeyBudget, _throttle.ByteBudget);

    internal static bool AllowsReservation(CatalogCheckpoint catalog, HandoffPressure pressure)
    {
        if (pressure == HandoffPressure.None)
            return true;
        if (CatalogHandoffThrottle.Admission.Blocked(pressure) || catalog.Ranges == null)
            return false;

        // Planning may outlast a healthy disk sample. Under soft pressure only the
        // first paced reservation may proceed. Existing transfers still drain.
        foreach (var item in catalog.Ranges.Metadata.Decisions)
        {
            if (item.Released == 0 && item.Change.IsTransfer)
                return false;
        }

        return true;
    }

    internal static Phase Classify(ulong? decisionIndex, bool continuation) => decisionIndex switch
    {
        > 0 => Phase.Decided,
        0 => Phase.Frozen,
        _ => continuation ? Phase.Continuation : Phase.Fresh,
    };

    internal void Observe(bool progress, HandoffPressure pressure, bool retry = false)
    {
        lock (_gate)
        {
            // A stale catalog revision can also require a retry. Skip that turn and
            // rotate candidates, but only measured pressure starts a cooling window.
            _throttle.Observe(progress && !retry, pressure);
            _pressured = retry || pressure != HandoffPressure.None;
            _rotate |= !progress && (retry || (pressure & HandoffPressure.Quorum) != HandoffPressure.None);
        }
    }

    internal bool TryAcquire(CatalogCheckpoint catalog, IReadOnlyList<Work> candidates, string localNode, [NotNullWhen(true)] out Lease? lease)
    {
        lock (_gate)
        {
            lease = null;
            if (catalog.Ranges is not { } ranges || catalog.Groups == null ||
                _active.Count >= (_pressured ? 1 : Math.Min(ranges.Metadata.Policy.Concurrency, _throttle.DrainLimit)))
                return false;

            // Prefer durable work, but periodically rotate over all eligible proposals, even after successful steps.
            var fair = _rotate || _preferred >= 3;
            var best = Select(catalog, ranges, candidates, fair);
            if (best < 0)
                return false;

            var selected = candidates[best];
            if (selected.Phase is Phase.Fresh or Phase.Continuation)
                _throttle.Started();

            var source = catalog.Groups.FindPlacement(selected.Identity.Parent.Owner)!;
            var target = catalog.Groups.FindPlacement(selected.Identity.Target)!;
            var shared = source.EffectiveVoters.AsSpan().Contains(localNode) && target.EffectiveVoters.AsSpan().Contains(localNode);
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

    internal bool TryStartSplit(bool parallel = false)
    {
        lock (_gate)
        {
            if (_active.Count != 0 || !_throttle.CanStart || (parallel && (_pressured || _throttle.Limit < 2)))
                return false;

            _throttle.Started();
            return true;
        }
    }

    private static bool TryCountReservations(RangeCatalogState ranges, RangeTransferIdentity id, out int reserved)
    {
        reserved = 0;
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

        return true;
    }

    private bool CanPropose(CatalogCheckpoint catalog, RangeCatalogState ranges, in Work work)
    {
        var id = work.Identity;
        if (!_throttle.CanStart || ranges.Metadata.Policy is { Paused: true } or { ObserveOnly: true } || (work.Phase != Phase.Fresh && work.Phase != Phase.Continuation) ||
            work.Phase == Phase.Fresh != (id.After == null) || !ranges.Routes.AsSpan().Contains(id.Parent) || RangeGroupLifecycle.IsDraining(catalog, id.Target) ||
            ranges.Metadata.Budget is not { } budget)
            return false;

        var proposed = new RangeChange(
            id.Plan,
            id.Attempt,
            id.SourceConfiguration,
            id.TargetConfiguration,
            [id.Parent],
            [id.Parent with { Owner = id.Target }])
        { After = id.After, Through = id.Through };
        if (!RangeBatchLedger.CanContinue(ranges.Metadata, proposed))
            return false;

        if (!TryCountReservations(ranges, id, out var reserved))
            return false;

        Span<(Guid Source, Guid Target)> pending = stackalloc (Guid, Guid)[5];
        pending[0] = (id.Parent.Owner, id.Target);
        var count = 1;
        foreach (var active in CollectionsMarshal.AsSpan(_active))
        {
            var other = active.Work.Identity;
            if (active.Work.Phase is Phase.Fresh or Phase.Continuation && RangeHandoffProof.Find(catalog, other) == null)
            {
                pending[count++] = (other.Parent.Owner, other.Target);
                reserved++;
            }
        }

        return reserved < Math.Min(_throttle.Limit, ranges.Metadata.Policy.Concurrency) && budget.AllowsTransfers(catalog, pending[..count]);
    }

    private bool Eligible(CatalogCheckpoint catalog, RangeCatalogState ranges, Work work)
    {
        var id = work.Identity;
        if (id.Cluster != catalog.ClusterId || !id.IsValid() || id.End != id.Parent.End || !Ready(id.Parent.Owner, id.SourceConfiguration) ||
            !Ready(id.Target, id.TargetConfiguration))
            return false;

        var inbound = 0;
        foreach (var active in CollectionsMarshal.AsSpan(_active))
        {
            var other = active.Work.Identity;
            if (id.Attempt == other.Attempt || id.Parent.Id == other.Parent.Id || id.Overlaps(other))
                return false;

            if (id.Parent.Owner == other.Parent.Owner || (id.Target == other.Target && ++inbound >= RangeExpansion.TargetLimit))
                return false;
        }

        // At most four permits globally, so even complete voter overlap respects the per-voter cap of four.
        return work.Phase is Phase.Decided or Phase.Frozen
            ? RangeHandoffProof.Find(catalog, id) is { Released: 0 } decision && decision.Decision != 0 == (work.Phase == Phase.Decided)
            : id.Start == id.Parent.Start && CanPropose(catalog, ranges, in work);

        bool Ready(Guid group, ulong configuration)
        {
            return catalog.Groups!.FindPlacement(group) is { Proof: { } proof, Learner: not { Promotion: null } } placement && !RangeGroupLifecycle.IsRetired(catalog, group) &&
                   (placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex) == configuration;
        }
    }

    private int Select(CatalogCheckpoint catalog, RangeCatalogState ranges, IReadOnlyList<Work> candidates, bool fair)
    {
        var start = _preferred >= 3 ? _fairCursor : _cursor;
        var best = -1;
        for (var offset = 0; offset < candidates.Count; offset++)
        {
            var i = (start + offset) % candidates.Count;
            var work = candidates[i];
            if (!fair && best >= 0 && work.Phase >= candidates[best].Phase)
                continue;

            if (!Eligible(catalog, ranges, work))
                continue;

            best = i;
            if (fair || work.Phase == Phase.Decided)
                break;
        }

        return best;
    }

    internal readonly record struct Work(RangeTransferIdentity Identity, Phase Phase);

    internal sealed class Lease : IDisposable
    {
        private readonly RangeBatchScheduler _owner;

        internal Lease(RangeBatchScheduler owner, Work work, CatalogHandoffThrottle throttle, bool shared, bool pressured)
        {
            _owner = owner;
            Work = work;
            KeyBudget = pressured ? CatalogHandoffThrottle.MinimumKeys : throttle.KeyBudget;
            ByteBudget = pressured ? CatalogHandoffThrottle.MinimumBytes : throttle.ByteBudget;
            ReadAhead = pressured ? 1 : throttle.ReadAhead;
            AllowPrecopy = throttle.CanPrecopy;
            MayReuseLocal = shared;
        }

        internal bool AllowPrecopy { get; }

        internal int ByteBudget { get; }

        internal int KeyBudget { get; }

        /// <summary>Gets a value indicating whether to check the local image against the transfer manifest before copying.</summary>
        internal bool MayReuseLocal { get; }

        internal int ReadAhead { get; }

        internal Work Work { get; }

        public void Dispose()
        {
            lock (_owner._gate)
                _ = _owner._active.Remove(this);
        }
    }
}
