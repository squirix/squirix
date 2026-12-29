using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Validates an incoming snapshot against the receiving node's committed ownership history.</summary>
internal sealed class RangeInstall
{
    private readonly Func<CatalogCheckpoint?> _catalog;
    private readonly RangeTransferPayload _payload;
    private readonly RangeServingPrefix _prefix;
    private CatalogCheckpoint? _checked;
    private bool _prepared;

    internal RangeInstall(RangeGroupImage image, Func<CatalogCheckpoint?> catalog, RangeTransferPayload payload)
    {
        _prefix = new RangeServingPrefix(image);
        _catalog = catalog;
        _payload = payload;
    }

    internal bool Covers(CacheKey key, in ReplicaEntryOrigin origin)
    {
        var image = _prefix.Image;
        return origin.IsKnown && origin.Group == image.Group && origin.Index <= image.Applied.Index && _prefix.CoversPhysical(
            image.Cluster,
            image.Applied.Index,
            image.Configuration,
            image.Applied.Term,
            key.Namespace,
            key.Key);
    }

    internal bool IsCurrent()
    {
        var image = _prefix.Image;
        if (_catalog() is not { Ranges: { Revision: > 0 } ranges } catalog || catalog.ClusterId != image.Cluster || RangeGroupLifecycle.IsRetired(catalog, image.Group))
            return false;

        if (ReferenceEquals(catalog, _checked))
            return true;

        var replay = _prefix.ForkReplay();
        if (replay.BlocksTransfer(image.Applied.Index) || !RangeGrantEffects.MatchesCatalog(image, catalog))
            return false;

        if (!MatchesOwnership(image, ranges, replay) || !MatchesHistory(image, catalog) || !MatchesTransfers(image, catalog, ranges, replay))
            return false;

        _checked = catalog;
        return true;
    }

    internal async ValueTask<bool> PrepareAsync(Func<RangeTransferRecord, CancellationToken, Task> persistSource, CancellationToken token)
    {
        if (!IsCurrent())
            return false;

        try
        {
            foreach (var frame in _prefix.Image.History)
            {
                if (RangeGeometryRecord.HasMarker(frame.Span))
                    continue;
                var record = RangeTransferRecord.Decode(frame.Span);
                if (record.Step == RangeTransferStep.Activate)
                    await persistSource(record, token).ConfigureAwait(false);
            }
        }
        catch (ReplicaUnseededException)
        {
            return false;
        }

        _prepared = IsCurrent();
        return _prepared;
    }

    internal async ValueTask RemoveAsync(CacheKey key)
    {
        var image = _prefix.Image;
        var through = new ReplicaEntryOrigin(image.Group, image.Applied.Index);
        if (_prepared && _payload.CurrentOrigin(key) is { } origin && origin.Group != image.Group)
            through = RemovalBoundary(key, in origin);
        _ = await _payload.RemoveThroughAsync(key, in through).ConfigureAwait(false);
    }

    internal void RequireWritable(CacheKey key, in ReplicaEntryOrigin incoming)
    {
        if (!Covers(key, in incoming))
            throw new InvalidDataException("A range snapshot carries a foreign or future entry.");

        var local = _payload.CurrentOrigin(key);
        if (local is not null && (!local.Value.IsKnown || local.Value.Group != incoming.Group || local.Value.Index > incoming.Index))
            throw new InvalidDataException("A range snapshot cannot replace a different or newer generation.");
    }

    internal async IAsyncEnumerable<CacheKey> WalkAsync(ReplicaGroupEntries entries)
    {
        var image = _prefix.Image;
        if (!_prepared || !IsCurrent())
            throw new InvalidDataException("A range wipe requires durable source barriers.");

        await foreach (var (key, entry) in entries.EnumeratePhysicalAsync(CancellationToken.None, _prefix).ConfigureAwait(false))
        {
            var origin = entry.ReplicaOrigin;
            if (!origin.IsKnown)
                throw new InvalidDataException("A physical range entry has no owning group.");
            if (origin.Group != image.Group)
            {
                if (!_prefix.CoversPhysical(image.Cluster, image.Applied.Index, image.Configuration, image.Applied.Term, key.Namespace, key.Key))
                    continue;

                // An absent row in the incoming snapshot may have been deleted after transfer.
                _ = RemovalBoundary(key, in origin);
            }
            else if (origin.Index > image.Applied.Index)
            {
                throw new InvalidDataException("The local group has already applied a newer entry.");
            }

            yield return key;
        }
    }

    private static bool MatchesHistory(RangeGroupImage image, CatalogCheckpoint catalog)
    {
        foreach (var frame in image.History)
        {
            if (RangeGeometryRecord.HasMarker(frame.Span))
            {
                var geometry = RangeGeometryRecord.Decode(frame.Span);
                if (RangeParticipant.Geometry.GeometryProof(catalog, geometry) is not { } decision || !RangeParticipant.Geometry.MatchesGeometry(decision, geometry))
                    return false;
                continue;
            }

            var record = RangeTransferRecord.Decode(frame.Span);
            if (RangeHandoffProof.Find(catalog, record.Identity) is not { } proof || !RangeHandoffProof.Matches(proof, record, false))
                return false;
        }

        return true;
    }

    private static bool MatchesOwnership(RangeGroupImage image, RangeCatalogState ranges, RangeTransferReplay replay)
    {
        // Apply can precede catalog publication. Compare the same physical coverage
        // without changing the serving rights of any child.
        var expectedOwnership = new HashSet<RangeRoute>(image.Owned);
        foreach (var decision in ranges.Metadata.Decisions)
        {
            var change = decision.Change;
            if (change.IsTransfer || change.Parents[0].Owner != image.Group)
                continue;

            if (!ReconcileOwnership(decision, replay, expectedOwnership))
                return false;
        }

        foreach (var route in ranges.Routes)
        {
            if (route.Owner == image.Group && !expectedOwnership.Remove(route))
                return false;
        }

        return expectedOwnership.Count == 0;
    }

    private static bool MatchesTransfer(RangeGroupImage image, CatalogCheckpoint catalog, RangeDecision item, RangeTransferReplay replay)
    {
        var id = RangeHandoffProof.Identity(catalog.ClusterId, item.Change);
        if (id.Parent.Owner != image.Group && id.Target != image.Group)
            return true;
        if (item.Decision == 0 && replay.Latest(id.Attempt) == null)
            return true;
        if (item is { Released: 0, Published: 0 })
            return false;
        if (item.Aborted)
            return true;
        var expected = id.Target == image.Group ? RangeTransferStep.Publish : RangeTransferStep.Retire;
        return replay.Latest(id.Attempt) is { } record && record.Step == expected && record.Identity == id;
    }

    private static bool MatchesTransfers(RangeGroupImage image, CatalogCheckpoint catalog, RangeCatalogState ranges, RangeTransferReplay replay)
    {
        foreach (var item in ranges.Metadata.Decisions)
        {
            if (!item.Change.IsTransfer)
                continue;
            if (!MatchesTransfer(image, catalog, item, replay))
                return false;
        }

        return true;
    }

    private static bool ReconcileOwnership(RangeDecision decision, RangeTransferReplay replay, HashSet<RangeRoute> expectedOwnership)
    {
        var change = decision.Change;
        var step = replay.Geometry(change.Attempt)?.Step;
        if (decision.Released != 0)
        {
            var terminal = decision.Aborted ? RangeGeometryStep.Abort : RangeGeometryStep.Release;
            return step == terminal;
        }

        return (decision.Published == 0 || step is RangeGeometryStep.Apply or RangeGeometryStep.Release) && (decision.Decision == 0 || decision.Aborted || step != null) &&
               (step != RangeGeometryStep.Apply || decision.Published != 0 || RestoreParents(change, expectedOwnership));
    }

    private static bool RestoreParents(RangeChange change, HashSet<RangeRoute> expectedOwnership)
    {
        foreach (var successor in change.Successors)
        {
            if (!expectedOwnership.Remove(successor))
                return false;
        }

        foreach (var parent in change.Parents)
        {
            if (!expectedOwnership.Add(parent))
                return false;
        }

        return true;
    }

    private ReplicaEntryOrigin RemovalBoundary(CacheKey key, in ReplicaEntryOrigin origin)
    {
        var hash = RangePartitioner.Hash(key.Key);
        foreach (var record in _prefix.ForkReplay().Participants)
        {
            var id = record.Identity;
            if (record.Step == RangeTransferStep.Publish && id.Parent.Owner == origin.Group && origin.Index < record.Freeze.Index && hash >= id.Start && hash < id.End &&
                RangeServingPrefix.Inside(id, hash, key.Namespace, key.Key))
                return new ReplicaEntryOrigin(origin.Group, record.Freeze.Index);
        }

        throw new InvalidDataException("A covered key lacks an exact local source fence.");
    }
}
