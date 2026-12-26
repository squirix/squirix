using System;
using System.Collections;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Group idempotency outcomes age on one clock: a restoring node never compares its clock with the capturing node's.</summary>
[Immutable]
public sealed class GroupIdempotencyClockTests : ServerUnitTestBase
{
    private const string GroupId = "group-clock";

    private static readonly TimeSpan AgeAtCapture = TimeSpan.FromMinutes(10);

    private static readonly DateTimeOffset Epoch = new(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private static readonly TimeSpan Retention = TimeSpan.FromHours(1);

    /// <summary>Collection leaves an inclusive exact hash fence even across compaction, installation and a clock rollback.</summary>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    public async Task CollectedFloorSurvivesInstallation(CancellationToken token)
    {
        using var sourceDir = new TempDirectory("floor-source");
        using var targetDir = new TempDirectory("floor-target");
        var composition = GroupComposition.Create(GroupId);
        var leader = new FakeTimeProvider(Epoch);
        var follower = new FakeTimeProvider(Epoch);
        var id = Guid.CreateVersion7(Epoch).ToString("N");
        var hash = RangePartitioner.Hash("key");
        var record = new GroupIdempotencyRecord("cache", id, new byte[] { 1 }, new byte[] { 2 }, GroupRecordKind.UserMutation, Epoch.UtcDateTime, Epoch.UtcDateTime, 1, 1)
        {
            RoutingKey = new byte[] { 107, 101, 121 },
        };
        await using var source = new FollowerLog(sourceDir, GroupId, composition, NullLogger<FollowerLog>.Instance, Options(leader));
        await source.OpenSeededAsync(token);
        _ = await source.AppendAsync(FollowerFoundationScenario.Append("leader", 1UL, 1UL, "a"), token);
        _ = await source.AdvanceCommitAsync(1UL, token);
        source.Idempotency.RestoreFromSnapshot([record], Epoch.UtcDateTime, []);
        leader.Advance(Retention);
        source.Idempotency.Expire();
        var snapshot = await FollowerSnapshotScenario.CompactThroughAsync(source, sourceDir, 1UL, token);
        _ = await Assert.That(snapshot.CommittedOutcomes.Count).IsEqualTo(0);
        await using (var target = new FollowerLog(targetDir, GroupId, composition, NullLogger<FollowerLog>.Instance, Options(follower)))
        {
            await target.OpenSeededAsync(token);
            _ = await target.AppendAsync(FollowerFoundationScenario.Append("leader", 1UL, 1UL, "a"), token);
            _ = await target.AdvanceCommitAsync(1UL, token);
            _ = await target.AdvanceAppliedAsync(1UL, token);
            _ = await Assert.That((await FollowerSnapshotScenario.InstallAsync(target, snapshot, 1UL, token)).Success).IsTrue();
            _ = await Assert.That(target.Idempotency.RetryHistory.Read(hash)).IsEqualTo(Epoch.ToUnixTimeMilliseconds());
        }

        await using var reopened = new FollowerLog(targetDir, GroupId, composition, NullLogger<FollowerLog>.Instance, Options(follower));
        await reopened.OpenAsync(token);
        var floor = reopened.Idempotency.RetryHistory.Read(hash);
        _ = await Assert.That(floor).IsEqualTo(Epoch.ToUnixTimeMilliseconds());
        _ = await Assert.That(ReplicaOperationWindow.CanStart(id, Epoch, floor)).IsFalse();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(id, Epoch, reopened.Idempotency.RetryHistory.Read(hash ^ 1))).IsTrue();
        _ = await Assert.That(reopened.Idempotency.RetryHistory.Read(hash ^ 1)).IsEqualTo(-1L);
    }

    /// <summary>Export preserves the age of resolved outcomes through the inclusive snapshot boundary.</summary>
    [Test]
    public async Task ExportRespectsSnapshotBoundary()
    {
        var clock = new FakeTimeProvider(Epoch);
        var state = new GroupIdempotencyState(4, Retention, clock);
        _ = state.Reserve("cache", "pending", [1], GroupRecordKind.UserMutation, 98, 1, GroupReserveKit.Unlogged);
        foreach (var (id, index) in new[] { ("later", 101UL), ("before", 99UL), ("boundary", 100UL) })
        {
            _ = state.Reserve("cache", id, [1], GroupRecordKind.UserMutation, index, 1, GroupReserveKit.Unlogged);
            _ = await Assert.That(state.TryResolve("cache", id, new byte[] { 9 }, index, 1)).IsTrue();
        }

        clock.Advance(AgeAtCapture);
        var outcomes = state.ExportResolved(out var capturedUtc, 100);
        _ = await Assert.That(outcomes.Count).IsEqualTo(2);
        _ = await Assert.That(outcomes).Contains(static record => record.LogIndex == 99);
        _ = await Assert.That(outcomes).Contains(static record => record.LogIndex == 100);
        foreach (var outcome in outcomes)
            _ = await Assert.That(capturedUtc - outcome.ResolvedUtc!.Value).IsEqualTo(AgeAtCapture);
    }

    /// <summary>A snapshot whose outcome is resolved after the capture time is never published: its age would be negative.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OutcomeAfterCaptureIsRefused(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-idempotency-clock-refused");
        await using (var seed = new FollowerLog(dir, GroupId, GroupComposition.Create(GroupId), NullLogger<FollowerLog>.Instance, TimeProvider.System))
            await seed.OpenSeededAsync(cancellationToken);

        var resolvedUtc = Epoch.UtcDateTime;
        var outcome = new GroupIdempotencyRecord("cache", "op", new byte[] { 201 }, new byte[] { 209 }, GroupRecordKind.UserMutation, resolvedUtc, resolvedUtc, 1UL, 1UL);
        var snapshot = new GroupSnapshot(GroupId, ReadOnlyMemory<byte>.Empty, 0UL, 1UL, 1UL, 1UL, [outcome], resolvedUtc - TimeSpan.FromMilliseconds(1));

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            new GroupSnapshotStore(dir, GroupId).PublishAsync(snapshot, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>Publication validates and copies each caller-owned outcome exactly once.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishReadsEachOutcomeOnce(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-snapshot-single-read");
        await using (var seed = new FollowerLog(dir, GroupId, GroupComposition.Create(GroupId), NullLogger<FollowerLog>.Instance, TimeProvider.System))
            await seed.OpenSeededAsync(cancellationToken);

        var resolvedUtc = Epoch.UtcDateTime;
        var record = new GroupIdempotencyRecord("cache", "op", new byte[] { 201 }, new byte[] { 209 }, GroupRecordKind.UserMutation, resolvedUtc, resolvedUtc, 1UL, 1UL);
        var records = new SingleReadOutcomes(in record);
        var snapshot = new GroupSnapshot(GroupId, ReadOnlyMemory<byte>.Empty, 0UL, 1UL, 1UL, 1UL, records, resolvedUtc);
        var store = new GroupSnapshotStore(dir, GroupId);

        await store.PublishAsync(snapshot, cancellationToken);
        var published = await store.ReadPublishedAsync(cancellationToken);

        _ = await Assert.That(records.Reads).IsEqualTo(1);
        _ = await Assert.That(published?.CommittedOutcomes.Count).IsEqualTo(1);
        _ = await Assert.That(published?.CommittedOutcomes[0].ResolvedUtc).IsEqualTo(resolvedUtc);
    }

    /// <summary>A node whose clock is hours ahead of or behind the capturing node keeps an outcome for exactly the rest of its window.</summary>
    /// <param name="skewHours">How far the restoring node's clock is from the capturing node's, in hours.</param>
    [Test]
    [Arguments(3)]
    [Arguments(-3)]
    public async Task RestoredAgeIgnoresNodeSkew(int skewHours)
    {
        var leader = new FakeTimeProvider(Epoch);
        var source = new GroupIdempotencyState(4, Retention, leader);
        Resolve(source);
        leader.Advance(AgeAtCapture);
        var outcomes = source.ExportResolved(out var capturedUtc);

        var follower = new FakeTimeProvider(Epoch + AgeAtCapture + TimeSpan.FromHours(skewHours));
        var target = new GroupIdempotencyState(4, Retention, follower);
        target.RestoreFromSnapshot(outcomes, capturedUtc, []);
        var restored = IsRetained(target);
        follower.Advance(Retention - AgeAtCapture - TimeSpan.FromSeconds(1));
        var lastSecond = IsRetained(target);
        follower.Advance(TimeSpan.FromSeconds(1));
        var expired = !IsRetained(target);

        _ = await Assert.That(restored).IsTrue();
        _ = await Assert.That(lastSecond).IsTrue();
        _ = await Assert.That(expired).IsTrue();
    }

    /// <summary>A restored outcome keeps aging on the monotonic clock, so it expires once the rest of its window has passed.</summary>
    [Test]
    public async Task RestoredOutcomeExpiresOnMonotonicClock()
    {
        var leader = new FakeTimeProvider(Epoch);
        var source = new GroupIdempotencyState(4, Retention, leader);
        Resolve(source);
        leader.Advance(AgeAtCapture);
        var outcomes = source.ExportResolved(out var capturedUtc);

        var follower = new WallSteppedClock(Epoch);
        var target = new GroupIdempotencyState(4, Retention, follower);
        target.RestoreFromSnapshot(outcomes, capturedUtc, []);

        // A backward wall step must not stretch the window.
        follower.StepWallClock(-TimeSpan.FromHours(5));
        follower.Advance(Retention - AgeAtCapture);

        _ = await Assert.That(IsRetained(target)).IsFalse();
    }

    /// <summary>
    /// A follower whose clock is hours ahead installs a leader snapshot, restarts from it, and still keeps the outcome for the rest of
    /// its window.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SkewedFollowerKeepsInstalledOutcome(CancellationToken cancellationToken)
    {
        using var sourceDir = new TempDirectory("squirix-idempotency-clock-source");
        using var targetDir = new TempDirectory("squirix-idempotency-clock-target");
        var composition = GroupComposition.Create(GroupId);
        var leader = new FakeTimeProvider(Epoch);
        var follower = new FakeTimeProvider(Epoch + AgeAtCapture + TimeSpan.FromHours(3));

        await using var source = new FollowerLog(sourceDir, GroupId, composition, NullLogger<FollowerLog>.Instance, Options(leader));
        await source.OpenSeededAsync(cancellationToken);
        _ = await source.AppendAsync(FollowerFoundationScenario.Append("leader", 1UL, 1UL, "a"), cancellationToken);
        _ = await source.AdvanceCommitAsync(1UL, cancellationToken);
        Resolve(source.Idempotency);
        leader.Advance(AgeAtCapture);
        var snapshot = await FollowerSnapshotScenario.CompactThroughAsync(source, sourceDir, 1UL, cancellationToken);

        bool installed;
        await using (var target = new FollowerLog(targetDir, GroupId, composition, NullLogger<FollowerLog>.Instance, Options(follower)))
        {
            await target.OpenSeededAsync(cancellationToken);
            _ = await target.AppendAsync(FollowerFoundationScenario.Append("leader", 1UL, 1UL, "a"), cancellationToken);
            _ = await target.AdvanceCommitAsync(1UL, cancellationToken);
            _ = await target.AdvanceAppliedAsync(1UL, cancellationToken);
            _ = await Assert.That((await FollowerSnapshotScenario.InstallAsync(target, snapshot, 1UL, cancellationToken)).Success).IsTrue();
            installed = IsRetained(target.Idempotency);
        }

        await using var reopened = new FollowerLog(targetDir, GroupId, composition, NullLogger<FollowerLog>.Instance, Options(follower));
        await reopened.OpenAsync(cancellationToken);
        var restarted = IsRetained(reopened.Idempotency);
        follower.Advance(Retention - AgeAtCapture);
        var expired = !IsRetained(reopened.Idempotency);

        _ = await Assert.That(installed).IsTrue();
        _ = await Assert.That(restarted).IsTrue();
        _ = await Assert.That(expired).IsTrue();
    }

    /// <summary>A forward step of the wall clock neither expires an outcome nor makes the snapshot report it older than it is.</summary>
    [Test]
    public async Task WallStepDoesNotAgeOutcome()
    {
        var clock = new WallSteppedClock(Epoch);
        var state = new GroupIdempotencyState(4, Retention, clock);
        Resolve(state);
        clock.Advance(AgeAtCapture);
        clock.StepWallClock(TimeSpan.FromHours(2));

        var retained = IsRetained(state);
        var outcomes = state.ExportResolved(out var capturedUtc);

        _ = await Assert.That(retained).IsTrue();
        _ = await Assert.That(capturedUtc - outcomes[0].ResolvedUtc!.Value).IsEqualTo(AgeAtCapture);
    }

    private static bool IsRetained(GroupIdempotencyState state) => state.Lookup("cache", "op", [1], out _) == GroupIdempotencyLookup.Found;

    private static FollowerLogOptions Options(TimeProvider clock) => new() { ShutdownTimeProvider = TimeProvider.System, TimeProvider = clock, IdempotencyRetention = Retention };

    private static void Resolve(GroupIdempotencyState state)
    {
        _ = state.Reserve("cache", "op", [1], GroupRecordKind.UserMutation, 1UL, 1UL, GroupReserveKit.Unlogged);
        _ = state.TryResolve("cache", "op", new byte[] { 9 }, 1UL, 1UL);
    }

    [Mutable]
    private sealed class SingleReadOutcomes : IReadOnlyList<GroupIdempotencyRecord>
    {
        private readonly GroupIdempotencyRecord _record;

        internal SingleReadOutcomes(in GroupIdempotencyRecord record)
        {
            _record = record;
        }

        public int Count => 1;

        internal int Reads { get; private set; }

        public GroupIdempotencyRecord this[int index]
        {
            get
            {
                ArgumentOutOfRangeException.ThrowIfNotEqual(index, 0);
                Reads++;
                return Reads == 1 ? _record : throw new InvalidOperationException("Outcome read more than once.");
            }
        }

        public IEnumerator<GroupIdempotencyRecord> GetEnumerator()
        {
            yield return this[0];
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
