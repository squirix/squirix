using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>After a restart the idempotency store keeps the outcomes with the newest log indexes, whether a snapshot or the log carries them.</summary>
[Immutable]
public sealed class ReplicaOutcomeRecoveryTests : ServerUnitTestBase
{
    private const string GroupId = "grp-outcome-recovery";
    private const string Scope = "client";

    private static readonly byte[] Fingerprint = [1, 2, 3];
    private static readonly byte[] Key = [107];

    private static readonly TimeSpan Retention = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Snapshot outcomes restore with their capture age and fill the store; the newest log outcomes take their places, so every retained
    /// log outcome replays and the stale snapshot outcomes are gone.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NewestLogOutcomesReplaceStale(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-outcome-recovery-newest");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            await CommitAsync(log, clock, ["a", "b", "c", "d"], 1UL, cancellationToken);
            _ = await log.CompactThroughAsync(4UL, cancellationToken);
            clock.Advance(TimeSpan.FromMinutes(16));
            log.Idempotency.Expire();
            await CommitAsync(log, clock, ["e", "f", "g", "h"], 5UL, cancellationToken);
        }

        clock.Advance(TimeSpan.FromSeconds(1));
        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(4);
        string[] restoredIds = ["e", "f", "g", "h"];
        for (var i = 0; i < restoredIds.Length; i++)
        {
            _ = await Assert.That(reopened.Idempotency.Lookup(Scope, restoredIds[i], Fingerprint, out var outcome)).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That((outcome.LogIndex, outcome.Term, outcome.OutcomePayload.Length)).IsEqualTo((ulong.CreateChecked(i + 5), 1UL, 1));
            _ = await Assert.That(outcome.OutcomePayload.Span[0]).IsEqualTo(byte.CreateChecked(i + 5));
            await SequenceAssert.EqualMemoryAsync(Fingerprint, outcome.OperationFingerprint);
        }

        foreach (var id in new[] { "a", "b", "c", "d" })
            _ = await Assert.That(reopened.Idempotency.Lookup(Scope, id, Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>
    /// A pinned tail entry keeps its place when the store is full: the newest log outcomes displace the oldest snapshot outcomes, and the
    /// store is trimmed to its capacity once the rebuild is done.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PinnedTailKeepsPlaceOverSnapshot(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-outcome-recovery-pin");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            await CommitAsync(log, clock, ["a", "b", "c", "d"], 1UL, cancellationToken);
            _ = await log.CompactThroughAsync(4UL, cancellationToken);
            await CommitAsync(log, clock, ["e", "f"], 5UL, cancellationToken);
        }

        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        _ = reopened.Idempotency.Reserve(Scope, "tail", Fingerprint, GroupRecordKind.UserMutation, 7UL, 1UL, GroupReserveKit.Logged);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(2);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "tail", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        foreach (var id in new[] { "d", "e", "f" })
            _ = await Assert.That(reopened.Idempotency.Lookup(Scope, id, Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Found);

        foreach (var id in new[] { "a", "b", "c" })
            _ = await Assert.That(reopened.Idempotency.Lookup(Scope, id, Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>The retention boundary controls whether the outcome is kept, while the read continues within the skew allowance.</summary>
    /// <param name="offsetTicks">The decision age relative to retention, in ticks.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(-1L)]
    [Arguments(0L)]
    [Arguments(1L)]
    public async Task ReadContinuesAcrossRetentionBoundary(long offsetTicks, CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-outcome-recovery-skew");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var age = Retention + TimeSpan.FromTicks(offsetTicks);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            await CommitAsync(log, clock, ["young"], 1UL, cancellationToken, TimeSpan.FromMinutes(1));
            await CommitAsync(log, clock, ["skewed"], 2UL, cancellationToken, age);
            await CommitAsync(log, clock, ["recent"], 3UL, cancellationToken);
        }

        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(offsetTicks < 0 ? 3 : 2);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "recent", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "young", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "skewed", Fingerprint, out _))
                        .IsEqualTo(offsetTicks < 0 ? GroupIdempotencyLookup.Found : GroupIdempotencyLookup.Miss);
    }

    /// <summary>An entry decided a moment less than the retention plus the clock skew allowance ago does not stop the read.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReadContinuesJustBeforeHorizonBoundary(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-outcome-recovery-before-stop");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            await CommitAsync(log, clock, ["young"], 1UL, cancellationToken, TimeSpan.FromMinutes(1));
            await CommitAsync(log, clock, ["boundary"], 2UL, cancellationToken, Retention + PolicyOptions.RfIdempotencyClockSkewAllowance - TimeSpan.FromTicks(1));
            await CommitAsync(log, clock, ["recent"], 3UL, cancellationToken);
        }

        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(2);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "young", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Found);
    }

    /// <summary>An entry decided exactly the retention plus the clock skew allowance ago stops the read, so the entries below it are not restored.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReadStopsAtHorizonBoundary(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-outcome-recovery-stop");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            await CommitAsync(log, clock, ["young"], 1UL, cancellationToken, TimeSpan.FromMinutes(1));
            await CommitAsync(log, clock, ["boundary"], 2UL, cancellationToken, Retention + PolicyOptions.RfIdempotencyClockSkewAllowance);
            await CommitAsync(log, clock, ["recent"], 3UL, cancellationToken);
        }

        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(1);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "young", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>The read stops at the first entry decided the retention plus the clock skew allowance ago, so no older entry is restored.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReadStopsPastRetentionAndSkewAllowance(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-outcome-recovery-horizon");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var beyondHorizon = Retention + PolicyOptions.RfIdempotencyClockSkewAllowance + TimeSpan.FromSeconds(1);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            await CommitAsync(log, clock, ["young"], 1UL, cancellationToken, TimeSpan.FromMinutes(1));
            await CommitAsync(log, clock, ["beyond"], 2UL, cancellationToken, beyondHorizon);
            await CommitAsync(log, clock, ["recent"], 3UL, cancellationToken);
        }

        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(1);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "recent", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "beyond", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "young", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>Reusing the source buffer cannot change the fingerprint or result saved for retries.</summary>
    [Test]
    public async Task RecoveredOutcomeOwnsRetainedFields()
    {
        byte[] previous = [7, 8];
        var record = new ReplicaLogRecord(1UL, 1UL, "op", Scope, Fingerprint, "user-mutation", "cache", Key, "remove", default, previous, 0, DateTime.UnixEpoch.Ticks, 0);
        var source = ReplicaLogCodec.Encode(in record);
        var decoded = ReplicaLogCodec.DecodeBorrowed(source).GetValueOrDefault();
        var outcome = ReplicaOutcomeRecovery.OutcomeOf(in decoded, true);
        Array.Clear(source);

        await SequenceAssert.EqualMemoryAsync(Fingerprint, outcome.OperationFingerprint);
        await SequenceAssert.EqualMemoryAsync(previous, outcome.OutcomePayload);
        await SequenceAssert.EqualMemoryAsync(Key, outcome.RoutingKey);
    }

    /// <summary>A committed removal carries its original routing key after snapshot compaction and restart.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RemovedKeyOutcomeSurvivesCompaction(CancellationToken token)
    {
        using var dir = new TempDirectory("removed-key-outcome");
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        byte[] outcome = [1, 9];
        await using (var log = await OpenAsync(dir, clock, token))
        {
            var remove = new ReplicaLogRecord(1, 1, "remove", Scope, Fingerprint, "user-mutation", "cache", Key, "remove", default, outcome, 0, clock.GetUtcNow().Ticks, 0);
            var entry = new FollowerLogEntry(1, 1, ReplicaLogCodec.Encode(in remove));
            var append = new FollowerLogAppendRequest("leader", 1, 0, 0, 0, new[] { entry });
            _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(1, token)).Success).IsTrue();
            _ = await Assert.That(await ReplicaOutcomeRecovery.RestoreAsync(log, clock, token, true)).IsEqualTo(1);
            clock.Advance(TimeSpan.FromSeconds(2));
            _ = await Assert.That((await log.AdvanceAppliedAsync(1, token)).Success).IsTrue();
            _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        await using var reopened = await OpenAsync(dir, clock, token);
        _ = await Assert.That(await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, token, true)).IsEqualTo(0);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "remove", Fingerprint, out var restored)).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualMemoryAsync(outcome, restored.OutcomePayload);
        await SequenceAssert.EqualMemoryAsync(Key, restored.RoutingKey);
        _ = await Assert.That((restored.LogIndex, restored.Term)).IsEqualTo((1UL, 1UL));

        clock.Advance(Retention - TimeSpan.FromSeconds(2));
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "remove", Fingerprint, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>An identity that ran again after its first outcome expired replays the newest outcome, not the stale one a snapshot carries.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReusedIdentityReplaysNewestOutcome(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-outcome-recovery-reuse");
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            await CommitAsync(log, clock, ["x"], 1UL, cancellationToken);
            _ = await log.CompactThroughAsync(1UL, cancellationToken);
            clock.Advance(TimeSpan.FromMinutes(16));
            log.Idempotency.Expire();
            await CommitAsync(log, clock, ["x"], 2UL, cancellationToken);
        }

        clock.Advance(TimeSpan.FromSeconds(1));
        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(1);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "x", Fingerprint, out var record)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(record.LogIndex).IsEqualTo(2UL);
        await SequenceAssert.EqualAsync<byte>([2], record.OutcomePayload.ToArray());
    }

    /// <summary>A committed membership entry never consumes capacity or creates a client retry outcome.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VotingEntryHasNoClientOutcome(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("voting-outcome");
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        await using (var log = await OpenAsync(dir, clock, cancellationToken))
        {
            var voting = ReplicaVotingConfiguration.Stable(3);
            var config = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n3"], in voting);
            var payload = new byte[ReplicaVotingRecordCodec.Measure(config)];
            ReplicaVotingRecordCodec.Write(config, payload);
            var append = new FollowerLogAppendRequest("n1", 1, 0, 0, 0, new[] { new FollowerLogEntry(1, 1, payload) });
            _ = await Assert.That((await log.AppendAsync(append, cancellationToken)).Success).IsTrue();
            await CommitAsync(log, clock, ["op"], 2, cancellationToken);
        }

        await using var reopened = await OpenAsync(dir, clock, cancellationToken);
        var restored = await ReplicaOutcomeRecovery.RestoreAsync(reopened, clock, cancellationToken);

        _ = await Assert.That(restored).IsEqualTo(1);
        _ = await Assert.That(reopened.Idempotency.Lookup(Scope, "op", Fingerprint, out var outcome)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(outcome.LogIndex).IsEqualTo(2UL);
    }

    /// <summary>Appends and commits one entry per identity, resolving each outcome with its log index as the payload.</summary>
    /// <param name="log">The log.</param>
    /// <param name="clock">The clock the decision times are stamped from.</param>
    /// <param name="ids">The operation identifiers, in log order.</param>
    /// <param name="firstIndex">The log index of the first entry.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <param name="decisionAge">How long before the clock time the decisions are stamped.</param>
    /// <returns>An asynchronous operation.</returns>
    private static async Task CommitAsync(
        FollowerLog log,
        FakeTimeProvider clock,
        string[] ids,
        ulong firstIndex,
        CancellationToken cancellationToken,
        TimeSpan decisionAge = default)
    {
        var index = firstIndex;
        foreach (var id in ids)
        {
            var outcome = new[] { Convert.ToByte(index) };
            var record = new ReplicaLogRecord(
                index,
                1UL,
                id,
                Scope,
                Fingerprint,
                "user-mutation",
                "cache",
                Key,
                "set",
                Fingerprint,
                outcome,
                0,
                (clock.GetUtcNow().UtcDateTime - decisionAge).Ticks,
                0);
            var entries = new FollowerLogEntry[] { new(index, 1UL, ReplicaLogCodec.Encode(in record)) };
            var request = new FollowerLogAppendRequest("leader", 1UL, index - 1UL, index == 1UL ? 0UL : 1UL, 0UL, entries);
            _ = await log.AppendAsync(request, cancellationToken);
            _ = log.Idempotency.Reserve(Scope, id, Fingerprint, GroupRecordKind.UserMutation, index, 1UL, GroupReserveKit.Unlogged);
            _ = log.Idempotency.TryResolve(Scope, id, outcome, index, 1UL);
            index++;
        }

        _ = await log.AdvanceCommitAsync(index - 1UL, cancellationToken);
        _ = await log.AdvanceAppliedAsync(index - 1UL, cancellationToken);
    }

    private static async Task<FollowerLog> OpenAsync(string dir, FakeTimeProvider clock, CancellationToken cancellationToken)
    {
        var options = new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, IdempotencyCapacity = 4, IdempotencyRetention = Retention, TimeProvider = clock };
        var log = new FollowerLog(dir, GroupId, GroupComposition.Create(GroupId), NullLogger<FollowerLog>.Instance, options);
        try
        {
            await log.OpenSeededAsync(cancellationToken);
            return log;
        }
        catch
        {
            await log.DisposeAsync();
            throw;
        }
    }
}
