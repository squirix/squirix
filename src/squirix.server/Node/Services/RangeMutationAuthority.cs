using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Bind the complete effect set to the serving prefix both before append and during ordered replay.</summary>
internal static class RangeMutationAuthority
{
    internal static RangeMutationCodec? Resolve(RangeServingPrefix prefix, CatalogCheckpoint? catalog, ReplicaLogRecord record)
    {
        var image = prefix.Image;
        var key = WireReader.Utf8.GetString(record.KeyPayload.Span);
        if (!Owns(key))
            return null;

        if (record.EvictedKey != null && !Owns(record.EvictedKey))
            return null;
        var authority = RouteFor(prefix, catalog, record.CacheName, key);
        if (string.Equals(record.MutationKind, ReplicaAtomicRemove.Kind, System.StringComparison.Ordinal))
        {
            if (!record.RangeFramed || authority == null)
                return null;

            foreach (var member in ReplicaAtomicRemove.ReadKeys(in record))
            {
                if (!Owns(member) || RouteFor(prefix, catalog, record.CacheName, member) != authority)
                    return null;
            }
        }

        return authority;

        bool Owns(string member)
        {
            return prefix.Covers(image.Cluster, image.Applied.Index, image.Configuration, image.Applied.Term, record.CacheName, member);
        }
    }

    internal static RangeMutationCodec? RouteFor(RangeServingPrefix prefix, CatalogCheckpoint? catalog, string cache, string key)
    {
        var image = prefix.Image;
        var hash = RangePartitioner.Hash(key);
        foreach (var route in image.Owned)
        {
            if (route.Start <= hash && hash < route.End)
                return new RangeMutationCodec(image.Cluster, route, image.Configuration);
        }

        // A published partial batch is served by its target before the parent map changes.
        var replay = prefix.ForkReplay();
        foreach (var item in replay.Participants)
        {
            var id = item.Identity;
            if (item.Step == RangeTransferStep.Publish && id.Through != null && id.Target == image.Group &&
                hash >= id.Start && hash < id.End && RangeServingPrefix.Inside(id, hash, cache, key) &&
                !replay.IsClosed(id) && RangeHandoffProof.Find(catalog, id) is { } decision && RangeHandoffProof.Matches(decision, item, false))
            {
                return new RangeMutationCodec(
                    image.Cluster,
                    decision.Change.Successors[0],
                    image.Configuration);
            }
        }

        return null;
    }

    internal static byte[] Prepare(RangeServingPrefix prefix, CatalogCheckpoint? catalog, in ReplicaLogRecord record)
    {
        // Historical effects still have to resolve against their original prefix during WAL replay.
        if (catalog != null && RangeGroupLifecycle.IsRetired(catalog, prefix.Image.Group))
            throw ServerOpContract.SlotTransferInProgress();

        var codec = Resolve(prefix, catalog, record) ?? Utils.ThrowHelper.Throw<RangeMutationCodec>(ServerOpContract.SlotTransferInProgress());
        if (string.Equals(record.RecordKind, GroupRecordKinds.UserMutation, System.StringComparison.Ordinal) &&
            !RangeRejectionFloor.Allows(prefix.Image.Floors, RangePartitioner.HashUtf8(record.KeyPayload.Span), record.OperationId))
            throw ServerOpContract.CommitOutcomeUnknown();

        foreach (var receipt in prefix.Image.Receipts)
        {
            if (string.Equals(receipt.OperationScope, record.OperationScope, System.StringComparison.Ordinal) && string.Equals(receipt.OperationId, record.OperationId, System.StringComparison.Ordinal))
                throw ServerOpContract.CommitOutcomeUnknown();
        }

        // Validate the same charge transition that ordered replay will apply before it can enter Raft.
        if (prefix.Image.Quota is { Limit: > 0 })
        {
            var effect = ReplicaCacheApplier.Resolve(in record, out _, out _);
            _ = RangeCharges.Apply(prefix.Image, in record, effect);
        }

        return codec.Encode(in record);
    }
}
