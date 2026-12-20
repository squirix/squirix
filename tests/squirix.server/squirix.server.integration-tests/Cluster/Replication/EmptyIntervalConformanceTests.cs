using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Compares committed empty-handoff boundaries and refusal paths with the protocol model.</summary>
public sealed class EmptyIntervalConformanceTests
{
    private const int Slot = 12_739;
    private const string Cache = "alpha";
    private const string Selected = "{123456789}a";
    private const string Neighbor = "{123456789}z";
    private static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffInterval Intent = new(Slot, Source, Target, 1, 7, 8, null, HandoffBoundary.FromKey(Cache, "{123456789}m"u8));
    private static readonly ReplicaSourceHandoffRecord Fence = new(1, Cluster, new(1, 1), ReplicaSourceHandoffAction.Freeze, Intent);

    /// <summary>Identifies the evidence available at the source.</summary>
    public enum SourceEvidence
    {
        /// <summary>The selected interval contains no evidence.</summary>
        None = 0,

        /// <summary>A write was applied before the fence.</summary>
        Write = 1,

        /// <summary>A resident record passed its deadline before committed removal.</summary>
        ElapsedDeadline = 2,

        /// <summary>A resolved outcome remains for a removed key.</summary>
        RemoveReceipt = 3,

        /// <summary>A mutation still needs a durable outcome.</summary>
        Pending = 4,

        /// <summary>The committed fence has yet to be applied.</summary>
        Unapplied = 5,

        /// <summary>The request names a different Raft term.</summary>
        WrongTerm = 6,

        /// <summary>The source has yet to reconstruct its outcomes.</summary>
        NotRebuilt = 7,
    }

    /// <summary>Checks the authoritative source projection, including races with creation and recovery.</summary>
    /// <param name="evidence">State present when the source evaluates the fence.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(SourceEvidence.None)]
    [Arguments(SourceEvidence.Write)]
    [Arguments(SourceEvidence.ElapsedDeadline)]
    [Arguments(SourceEvidence.RemoveReceipt)]
    [Arguments(SourceEvidence.Pending)]
    [Arguments(SourceEvidence.Unapplied)]
    [Arguments(SourceEvidence.WrongTerm)]
    [Arguments(SourceEvidence.NotRebuilt)]
    public async Task SourceCertificateTraceMatchesModel(SourceEvidence evidence, CancellationToken token)
    {
        using var directory = new TempDirectory("empty-interval-source");
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        ICacheOwner<StoredValue> cache = NewCache(clock);
        await using var log = Open(directory, Source, clock);
        await log.OpenSeededAsync(token);
        await InsertAsync(cache, Neighbor, null, token);
        await PrepareSourceEvidenceAsync(evidence, cache, log, clock.GetUtcNow().UtcDateTime, token);
        await AppendFenceAsync(log, token);

        var exact = evidence != SourceEvidence.WrongTerm;
        var applied = evidence != SourceEvidence.Unapplied;
        var request = exact ? Fence : Fence with { Position = new(1, 2) };
        var proposed = await EmptyHandoffCertificate.ProposeAsync(cache, log, request, applied ? 1UL : 0, token);
        var expected = EmptyIntervalTrace.CanCertify(exact, applied, evidence is SourceEvidence.Write or SourceEvidence.ElapsedDeadline or SourceEvidence.RemoveReceipt or SourceEvidence.Pending or SourceEvidence.NotRebuilt);
        _ = await Assert.That(proposed != null).IsEqualTo(expected);
    }

    /// <summary>Smaller byte and key budgets cut the next interval independently while preserving its suffix.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task PlannerAppliesKeyAndByteLimits(CancellationToken token)
    {
        using var directory = new TempDirectory("handoff-planning-budget");
        ICacheOwner<StoredValue> cache = NewCache(TimeProvider.System);
        await using var log = Open(directory, Source, TimeProvider.System);
        await log.OpenSeededAsync(token);
        var value = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(new byte[160 * 1024]), 1);
        foreach (var key in new[] { "{123456789}a", "{123456789}b", "{123456789}c", "{123456789}d" })
            await cache.InsertRecoveryAsync(new CacheKey(Cache, key), value, token);

        var planner = new ReplicaSourceImageCopy(cache, new CatalogHandoffEvents(NullLogger<CatalogHandoffEvents>.Instance));
        var unbegun = Intent with { AttemptIndex = 0, Upper = null };
        var healthy = await planner.PlanUpperAsync(log, unbegun, token);
        var constrainedKeys = await planner.PlanUpperAsync(log, unbegun, token, 1);
        var constrainedBytes = await planner.PlanUpperAsync(log, unbegun, token, byteBudget: HandoffFields.ImageChunkBytes);
        var tail = await planner.PlanUpperAsync(log, unbegun with { Lower = constrainedBytes }, token);
        var next = HandoffBoundary.FromKey(Cache, "{123456789}b"u8);
        _ = await Assert.That(healthy).IsEqualTo(HandoffBoundary.FromKey(Cache, "{123456789}c"u8));
        _ = await Assert.That(constrainedKeys).IsEqualTo(next);
        _ = await Assert.That(constrainedBytes).IsEqualTo(next);
        _ = await Assert.That(tail).IsNull();
    }

    /// <summary>Restores the source seal and replays the target in a higher term with the exact catalog evidence.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RecoveredSealsAndActivationMatchModel(CancellationToken token)
    {
        using var sourceDirectory = new TempDirectory("empty-interval-source");
        using var targetDirectory = new TempDirectory("empty-interval-target");
        var seal = await PersistSourceSealAsync(sourceDirectory, token);
        await using var source = Open(sourceDirectory, Source, TimeProvider.System);
        await source.OpenAsync(token);

        var sourceStage = await ReadStageAsync(source, 2, token);
        var sourceCertified = EmptyHandoffCertificate.Matches(Receipt(sourceStage), Fence.Position);
        _ = await Assert.That(sourceCertified).IsTrue();
        _ = await AssertDecisionAsync(null, sourceCertified, false);
        var targetSeal = seal with { SourceImage = false, Position = new(1, 2) };
        await using (var written = Open(targetDirectory, Target, TimeProvider.System))
        {
            await written.OpenSeededAsync(token);
            await AppendStageAsync(written, targetSeal, token);
        }

        await using var target = Open(targetDirectory, Target, TimeProvider.System);
        await target.OpenAsync(token);
        var targetStage = await ReadStageAsync(target, 1, token);
        _ = await AssertDecisionAsync(Receipt(targetStage with { SourceFreeze = new(1, 2) }), sourceCertified, false);
        var decision = await AssertDecisionAsync(Receipt(targetStage), sourceCertified, true);
        await AssertActivationAsync(target, targetSeal, decision!, token);

        var recoveredAuthority = new ReplicaSourceAuthority();
        IFollowerLog committedSource = source;
        recoveredAuthority.Restore(await committedSource.ReadSourceFencesAsync(2, token));
        var servingBeforePublish = EmptyIntervalTrace.Serving(true, false, true, true);
        _ = await Assert.That(!recoveredAuthority.Blocks(Cache, Selected)).IsEqualTo(servingBeforePublish.Source);
        _ = await Assert.That(recoveredAuthority.Blocks(Cache, Neighbor)).IsFalse();
    }

    private static async Task PrepareSourceEvidenceAsync(
        SourceEvidence evidence, ICacheOwner<StoredValue> cache, FollowerLog log, DateTime now, CancellationToken token)
    {
        if (evidence == SourceEvidence.NotRebuilt)
            return;

        log.Idempotency.MarkOutcomesRebuilt();
        if (evidence is SourceEvidence.Write or SourceEvidence.ElapsedDeadline)
            await InsertAsync(cache, Selected, evidence == SourceEvidence.Write ? null : now.AddTicks(-1), token);
        if (evidence == SourceEvidence.RemoveReceipt)
        {
            var removed = new GroupIdempotencyRecord(
                Cache, "retained-remove", new byte[] { 1 }, ReplicaOutcomeCodec.Applied, GroupRecordKind.UserMutation, now, now, 1, 1)
            {
                RoutingKey = Encoding.UTF8.GetBytes(Selected),
            };
            log.Idempotency.RestoreFromSnapshot([removed], now, []);
            log.Idempotency.MarkOutcomesRebuilt();
        }

        if (evidence == SourceEvidence.Pending)
            _ = log.Idempotency.Reserve(Cache, "unresolved", [1], GroupRecordKind.UserMutation, 1, 1, new GroupReserveOptions(false, 0, Encoding.UTF8.GetBytes(Selected)));
    }

    private static async Task<ReplicaTargetStageRecord> PersistSourceSealAsync(string directory, CancellationToken token)
    {
        await using var log = Open(directory, Source, TimeProvider.System);
        await log.OpenSeededAsync(token);
        log.Idempotency.MarkOutcomesRebuilt();
        await AppendFenceAsync(log, token);
        var candidate = await EmptyHandoffCertificate.ProposeAsync(NewCache(TimeProvider.System), log, Fence, 1, token);
        _ = await Assert.That(candidate).IsNotNull();
        var seal = candidate! with { SourceImage = true, Position = new(2, 1) };
        await AppendStageAsync(log, seal, token);
        return seal;
    }

    private static async Task<CatalogTransferDecision?> AssertDecisionAsync(HandoffPeerReceipt? receipt, bool sourceCertified, bool targetReady)
    {
        var proof = EmptyHandoffCertificate.TargetDecision(receipt, Fence.Position);
        _ = await Assert.That(proof != null).IsEqualTo(EmptyIntervalTrace.CanDecide(sourceCertified, targetReady));
        return proof;
    }

    private static async Task AssertActivationAsync(
        FollowerLog log, ReplicaTargetStageRecord targetSeal, CatalogTransferDecision decision, CancellationToken token)
    {
        var activate = targetSeal with
        {
            Action = ReplicaTargetStageAction.Activate,
            Position = new(2, 3),
            ActivationDecisionIndex = Intent.AttemptIndex + 1,
            SourceFreeze = decision.Freeze,
            SealedAt = decision.Ready,
            Digest = decision.ManifestDigest,
        };
        var stage = await ReadStageAsync(log, 1, token);
        _ = await Assert.That(stage.AcceptsActivation(activate with { SealedAt = new HandoffLogPosition(1, 1) })).IsFalse();
        _ = await Assert.That(stage.AcceptsActivation(activate)).IsTrue();
        await AppendStageAsync(log, activate, token);
        var applied = await ReadStageAsync(log, 2, token);
        _ = await Assert.That(applied.ActivationDecisionIndex).IsEqualTo(activate.ActivationDecisionIndex);
        _ = await Assert.That(applied.ChunkIndexes).IsEmpty();
        await AssertEmptyImageApplicationAsync(log, activate, token);
    }

    private static async Task AssertEmptyImageApplicationAsync(FollowerLog log, ReplicaTargetStageRecord activate, CancellationToken token)
    {
        ICacheOwner<StoredValue> cache = NewCache(TimeProvider.System);
        await InsertAsync(cache, Selected, null, token);
        await InsertAsync(cache, Neighbor, null, token);
        var catalog = new ActivationAuthority();
        var activation = new ReplicaTargetActivation(new RequestCacheAdapter<StoredValue>(cache), cache, static _ => null, catalog);

        _ = await NodeAsyncAssert.ThrowsAsync<ReplicaUnseededException>(
            activation.ApplyAsync(log, activate, [], token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(cache.GetValue(new CacheKey(Cache, Selected), token).Found).IsTrue();

        catalog.Decision = activate.ActivationDecisionIndex;
        await activation.ApplyAsync(log, activate, [], token);
        _ = await Assert.That(cache.GetValue(new CacheKey(Cache, Selected), token).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(new CacheKey(Cache, Neighbor), token).Value.Integer).IsEqualTo(42L);
    }

    private static HandoffPeerReceipt Receipt(ReplicaTargetStageState stage) =>
        new() { Position = stage.SourceFreeze, Freeze = stage.SourceFreeze, Ready = stage.Ready, Chunks = stage.ChunkCount, Digest = stage.Digest };

    private static async Task<ReplicaTargetStageState> ReadStageAsync(IFollowerLog log, ulong index, CancellationToken token)
    {
        var stage = await log.ReadTargetStageAsync(Slot, index, token);
        _ = await Assert.That(stage).IsNotNull();
        return stage!;
    }

    private static Task AppendFenceAsync(FollowerLog log, CancellationToken token) =>
        AppendAsync(log, new FollowerLogEntry(Fence.Position.Index, Fence.Position.Term, ReplicaSourceHandoffCodec.Encode(Fence)), token);

    private static Task AppendStageAsync(FollowerLog log, ReplicaTargetStageRecord record, CancellationToken token) =>
        AppendAsync(log, new FollowerLogEntry(record.Position.Index, record.Position.Term, ReplicaTargetStageCodec.Encode(record)), token);

    private static async Task AppendAsync(FollowerLog log, FollowerLogEntry entry, CancellationToken token)
    {
        var before = await log.GetStatusAsync(token);
        var request = new FollowerLogAppendRequest($"term-{entry.Term}", entry.Term, before.LastLogIndex, before.LastLogTerm, before.CommitIndex, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(entry.LogIndex, token)).Success).IsTrue();
    }

    private static FollowerLog Open(string directory, Guid group, TimeProvider clock)
    {
        var name = group.ToString("N");
        return new FollowerLog(directory, name, GroupComposition.Create(name), NullLogger<FollowerLog>.Instance, clock);
    }

    private static AcorinCacheAdapter<StoredValue> NewCache(TimeProvider clock) =>
        new(new NodeCache<SlotValue>(clock, null, (null, true), expiry: DeadlineAuthority.CommittedRecords), clock);

    private static ValueTask InsertAsync(ICacheOwner<StoredValue> cache, string key, DateTime? expires, CancellationToken token) =>
        cache.InsertRecoveryAsync(new CacheKey(Cache, key), new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42), 1, expires), token);

    private sealed class ActivationAuthority : ISlotEpochAuthority
    {
        internal ulong Decision { get; set; }

        public bool IsPublishedSource(Guid source, ulong index, string cache, string key) => false;

        public bool ServesAfter(string group, string cache, string key, int slot, ulong epoch) => false;

        public bool HasPublishedActivation(HandoffInterval intent, ulong decisionIndex) => false;

        public bool? IsSourceAssignedLocally(Guid source, ulong decisionIndex) => false;

        public bool? CanApplyActivation(HandoffInterval intent, ulong decisionIndex, string cache, string key) =>
            Decision == 0 ? null : decisionIndex == Decision && intent == Intent;
    }
}
