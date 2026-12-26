using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

internal static partial class RangeReplaySetup
{
    internal sealed class QuotaFixture
    {
        private readonly CatalogCheckpoint _catalog;
        private readonly RangeTransferPayload _payload;
        private readonly RequestCacheAdapter<StoredValue> _local;

        internal QuotaFixture(FusedWriteHarness harness)
        {
            Plan = Source with { GroupId = RangeGroupAllocation.InitialGroupId(ClusterId, 0) };
            var route = Parent with { Owner = Plan.GroupId };
            var move = Change with { Parents = [route] };
            Move = RangePartitioner.Hash("held") < RangePartitioner.Hash("gone")
                ? move with { Through = HandoffBoundary.FromKey("cache", "held"u8) }
                : move with { After = HandoffBoundary.FromKey("cache", "gone"u8) };
            var state = Catalog(new RangeDecision(Move, 6));
            var ranges = state.Ranges!;
            _catalog = state with { Ranges = ranges with { Routes = [route], Metadata = ranges.Metadata with { NamespaceQuota = new RangeNamespaceQuota(1, 1) } } };
            var store = new NodeCache<StoredValue>(
                Clock,
                null,
                new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo },
                DeadlineAuthority.CommittedRecords,
                (_, _) => Plan.StorageId);
            Owner = new AcorinCacheAdapter<StoredValue>(store, Clock);
            _local = new RequestCacheAdapter<StoredValue>(Owner);
            _payload = new RangeTransferPayload(new NodeCache<SlotValue>(Clock, null, (null, true)).RangeKeys(), Owner.RawReader, harness.Cache);
            Participant = CreateParticipant();
        }

        internal FakeTimeProvider Clock { get; } = new(DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000));

        internal CatalogGroupPlan Plan { get; }

        internal RangeChange Move { get; }

        internal RangeParticipant Participant { get; }

        internal ICacheOwner<StoredValue> Owner { get; }

        internal RangeParticipant CreateParticipant() => new(
            ClusterId,
            Plan.GroupId,
            () => _catalog,
            _payload,
            static (_, _) => throw new InvalidOperationException("Unexpected source activation."));

        internal async Task<IFollowerLog> OpenGroupAsync(ReplicaGroupRegistry registry, CancellationToken token)
        {
            var log = await OpenAsync(registry, Plan, token);
            _ = await log.AdvanceCommitAsync(1, token);
            _ = await log.AdvanceAppliedAsync(1, token);
            _ = await Participant.RestoreAsync(log, 1, token);

            // A real leader rebuilds committed outcomes before accepting its first client mutation.
            _ = await ReplicaOutcomeRecovery.RestoreAsync(log, Clock, token, true);
            _ = await Assert.That(log.Idempotency.OutcomesRebuilt).IsTrue();
            return log;
        }

        internal ReplicaMutationFactory Factory(Func<CacheKey, string, (bool Exists, CacheKey? Victim)>? inspect) =>
            new(_local, Plan.StorageId, 2, Clock, NullLogger.Instance)
            {
                EntryPolicy = new ReplicaEntryPolicy(ClusterId, true, 3),
                RangeWriter = Participant,
                InspectGrant = inspect,
            };

        internal PreparedReplicaMutation Set(ReplicaMutationFactory factory, CacheKey key, ulong index, DateTime? deadline = null) =>
            factory.PrepareSet(
                Guid.CreateVersion7(Clock.GetUtcNow()).ToString("N"),
                key.Namespace,
                key.Key,
                new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(Convert.ToInt64(index)), 1, deadline),
                index);

        internal async Task<RangeGroupImage> CommitAsync(IFollowerLog log, PreparedReplicaMutation mutation, CancellationToken token)
        {
            var index = mutation.LogIndex;
            var entry = new FollowerLogEntry(index, mutation.Term, mutation.CanonicalPayload);
            var request = new FollowerLogAppendRequest("b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1, new[] { entry });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await log.AdvanceCommitAsync(index, token);
            var applied = await Participant.ApplyMutationAsync(entry, _local, log.Idempotency, token);
            _ = await log.AdvanceAppliedAsync(index, token);
            return applied.Image;
        }
    }
}
