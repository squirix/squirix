using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.UnitTests.Node.Services;

internal static partial class RangeParticipantSetup
{
    internal sealed class ReceiverView : INodeLocator
    {
        private static readonly HandoffLogPosition Fence = new(3, 2);

        private static readonly RangeTransferRecord Seal = new(
            Identity,
            new HandoffLogPosition(2, 2),
            RangeTransferStep.Seal,
            Fence,
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(2, 2));

        private static readonly RangeTransferRecord Activation = Seal with
        {
            Step = RangeTransferStep.Activate,
            Position = new HandoffLogPosition(3, 2),
            Decision = new HandoffLogPosition(8, 3),
        };

        private static readonly RangeTransferRecord Publication = Activation with
        {
            Step = RangeTransferStep.Publish,
            Position = new HandoffLogPosition(4, 2),
            Publication = new HandoffLogPosition(10, 3),
        };

        private readonly CatalogGroupDirectory _groups = BarrierGroups();
        private readonly NodeCache<SlotValue> _inventory;

        private CatalogCheckpoint _catalog = Catalog(new RangeDecision(Change, 6));

        internal ReceiverView(FusedWriteHarness storage)
        {
            _inventory = new NodeCache<SlotValue>(storage.Clock, null, (null, true));
            Entries = new ReplicaGroupEntries(storage.Physical, this, _inventory.RangeKeys(), storage.Physical.RawReader);
            Payload = new RangeTransferPayload(_inventory.RangeKeys(), storage.Physical.RawReader, storage.Cache);
        }

        internal ReplicaGroupEntries Entries { get; }

        internal RangeTransferPayload Payload { get; }

        public string GetOwner(string cacheName, string key) => Read().Ranges!.Routes[0].Owner.ToString("N");

        internal static GroupSnapshot SourceSnapshot() => Snapshot(Image(Source));

        internal static GroupSnapshot TargetSnapshot() => Snapshot(
            Image(Target) with
            {
                Owned = [Child],
                Applied = new HandoffLogPosition(5, 2),
                Floors = [new RangeRejectionFloor(0, Child.End, -1)],
                History = [Seal.Encode(), Activation.Encode(), Publication.Encode()],
            });

        internal void Publish() => Volatile.Write(
            ref _catalog,
            Catalog(new RangeDecision(Change, 6, Fence, Seal.Position, Seal.Digest, 8, false, Activation.Position, 10, DecisionTerm: 3, PublicationTerm: 3)));

        internal async Task<GroupSnapshot> PublishAsync(ReplicaStateSink sink, CancellationToken token)
        {
            var snapshot = TargetSnapshot();
            _ = await Assert.That(sink.ValidatesRange(in snapshot)).IsFalse();
            Publish();
            _ = await Assert.That(sink.ValidatesRange(in snapshot)).IsTrue();
            _ = await Assert.That(await sink.PrepareRangeAsync(Target.StorageId, token)).IsTrue();
            return snapshot;
        }

        internal CatalogCheckpoint Read() => Volatile.Read(ref _catalog) with { Groups = _groups };

        internal void Track(string cache, string key, CancellationToken token) => _inventory.Set(
            new SlotKey(cache, key),
            new SlotEntry<SlotValue>(SlotValue.FromText("tracked")),
            token);

        private static GroupSnapshot Snapshot(RangeGroupImage image) => new(
            image.Group.ToString("N"),
            default,
            1,
            image.Applied.Term,
            image.Applied.Index,
            image.Applied.Index,
            [],
            DateTime.UnixEpoch)
        {
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
            RangeImage = image.Pack(),
        };
    }
}
