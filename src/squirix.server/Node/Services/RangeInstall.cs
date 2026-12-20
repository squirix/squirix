using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Validates an incoming snapshot against the receiving node's committed ownership history.</summary>
internal sealed class RangeInstall
{
    private readonly RangeServingPrefix _prefix;
    private readonly Func<CatalogCheckpoint?> _catalog;
    private readonly RangeTransferPayload _payload;
    private CatalogCheckpoint? _checked;
    private bool _prepared;

    internal RangeInstall(RangeGroupImage image, Func<CatalogCheckpoint?> catalog, RangeTransferPayload payload)
    {
        _prefix = new RangeServingPrefix(image);
        _catalog = catalog;
        _payload = payload;
    }

    internal bool IsCurrent()
    {
        var image = _prefix.Image;
        if (_catalog() is not { Ranges: { Revision: > 0 } ranges } catalog || catalog.ClusterId != image.Cluster)
            return false;

        if (ReferenceEquals(catalog, _checked))
            return true;

        var replay = _prefix.ForkReplay();
        if (replay.Pins(image.Applied.Index))
            return false;

        int owned = 0;
        foreach (var route in ranges.Routes)
        {
            if (route.Owner != image.Group)
                continue;
            if (!image.Owned.AsSpan().Contains(route))
                return false;
            owned++;
        }

        if (owned != image.Owned.Length)
            return false;

        foreach (var frame in image.History)
        {
            var record = RangeTransferRecord.Decode(frame.Span);
            if (RangeHandoffProof.Find(catalog, record.Identity) is not { } proof ||
                !RangeHandoffProof.Matches(proof, record, false))
                return false;
        }

        foreach (var item in ranges.Metadata.Decisions)
        {
            if (!item.Change.IsTransfer)
                continue;
            var id = RangeHandoffProof.Identity(catalog.ClusterId, item.Change);
            if (id.Parent.Owner != image.Group && id.Target != image.Group)
                continue;
            if (item.Decision == 0 && replay.Latest(id.Attempt) == null)
                continue;
            if (item.Released == 0 && item.Published == 0)
                return false;
            if (item.Aborted)
                continue;
            var expected = id.Target == image.Group ? RangeTransferStep.Publish : RangeTransferStep.Retire;
            if (replay.Latest(id.Attempt) is not { } record || record.Step != expected || record.Identity != id)
                return false;
        }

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

    internal bool Covers(CacheKey key, ReplicaEntryOrigin origin)
    {
        var image = _prefix.Image;
        return origin.IsKnown && origin.Group == image.Group && origin.Index <= image.Applied.Index &&
            _prefix.Covers(image.Cluster, image.Applied.Index, image.Configuration, image.Applied.Term, key.Namespace, key.Key);
    }

    internal async IAsyncEnumerable<CacheKey> Walk(ReplicaGroupEntries entries)
    {
        var image = _prefix.Image;
        if (!_prepared || !IsCurrent())
            throw new InvalidDataException("A range wipe requires durable source barriers.");

        await foreach (var item in entries.EnumeratePhysicalAsync(CancellationToken.None, _prefix).ConfigureAwait(false))
        {
            var origin = item.Entry.ReplicaOrigin;
            if (!origin.IsKnown)
                throw new InvalidDataException("A physical range entry has no owning group.");
            if (origin.Group != image.Group)
            {
                if (!_prefix.Covers(image.Cluster, image.Applied.Index, image.Configuration, image.Applied.Term, item.Key.Namespace, item.Key.Key))
                    continue;

                // An absent row in the incoming snapshot may have been deleted after transfer.
                _ = RemovalBoundary(item.Key, origin);
            }
            else if (origin.Index > image.Applied.Index)
                throw new InvalidDataException("The local group has already applied a newer entry.");
            yield return item.Key;
        }
    }

    internal async ValueTask RemoveAsync(CacheKey key)
    {
        var image = _prefix.Image;
        var through = new ReplicaEntryOrigin(image.Group, image.Applied.Index);
        if (_prepared && _payload.CurrentOrigin(key) is { } origin && origin.Group != image.Group)
            through = RemovalBoundary(key, origin);
        await _payload.RemoveThroughAsync(key, through).ConfigureAwait(false);
    }

    private ReplicaEntryOrigin RemovalBoundary(CacheKey key, ReplicaEntryOrigin origin)
    {
        var hash = RangePartitioner.Hash(key.Key);
        foreach (var record in _prefix.ForkReplay().Participants)
        {
            var id = record.Identity;
            if (record.Step == RangeTransferStep.Publish && id.Parent.Owner == origin.Group && origin.Index < record.Freeze.Index &&
                hash >= id.Start && hash < id.End && RangeServingPrefix.Inside(id, hash, key.Namespace, key.Key))
                return new ReplicaEntryOrigin(origin.Group, record.Freeze.Index);
        }

        throw new InvalidDataException("A covered key lacks an exact local source fence.");
    }

    internal void RequireWritable(CacheKey key, ReplicaEntryOrigin incoming)
    {
        if (!Covers(key, incoming))
            throw new InvalidDataException("A range snapshot carries a foreign or future entry.");

        var local = _payload.CurrentOrigin(key);
        if (local.HasValue && (!local.Value.IsKnown || local.Value.Group != incoming.Group || local.Value.Index > incoming.Index))
            throw new InvalidDataException("A range snapshot cannot replace a different or newer generation.");
    }
}
