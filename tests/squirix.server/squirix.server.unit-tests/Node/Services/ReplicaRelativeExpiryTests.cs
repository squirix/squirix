using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Relative TTLs use the time agreed by the voting group even when its leader clock is wrong.</summary>
public sealed class ReplicaRelativeExpiryTests : ServerUnitTestBase
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(30);
    private static readonly DateTimeOffset Reference = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>Without two compatible clock samples the relative write fails before mutation and a timeless write remains possible.</summary>
    [Test]
    public async Task ConflictingClocksRefuseOnlyRelativeWrite()
    {
        var cache = new StubCache();
        var log = new EventRecordingLogger();
        var factory = Create(cache, -60, false, log);
        var refusal = NodeExceptionAssert.For<ServerCallException>().Throws(factory, static current => _ = current.PrepareSet("ttl", "cache", "a", Expiring(), 1));
        _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ExpirationPendingDetail));
        _ = await Assert.That(refusal.RefusedBeforeAppend).IsTrue();
        _ = await Assert.That(log.FindMessage(4089)).Contains("group=g term=7 leaderSlot=0 oldVoters=7 newVoters=7 missingMask=4 staleMask=0");
        _ = await Assert.That(cache.Applied.IsEmpty).IsTrue();
        var stable = factory.PrepareSet("stable", "cache", "a", Entry("value"), 1);
        _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(stable.CanonicalPayload)?.ExpiresUtcTicks).IsEqualTo(0L);
    }

    /// <summary>A stale observation cannot authorize a TTL until a fresh majority is available.</summary>
    [Test]
    public async Task FreshSampleRestoresClockQuorum()
    {
        var clock = new FakeTimeProvider(Reference);
        var log = new EventRecordingLogger();
        var guard = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(2));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = Reference.UtcTicks };
        guard.Observe(1, in sample);
        clock.Advance(TimeSpan.FromSeconds(3));
        var now = clock.GetUtcNow().UtcDateTime;
        var refusal = NodeExceptionAssert.For<ServerCallException>().Throws((guard, now, log), static state => _ = state.guard.RelativeStart(state.now, state.log, "g"));
        _ = await Assert.That(refusal.RefusedBeforeAppend).IsTrue();
        _ = await Assert.That(log.FindMessage(4089)).Contains("missingMask=4 staleMask=2");
        var fresh = sample with { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = now.Ticks };
        guard.Observe(1, in fresh);
        _ = await Assert.That(guard.RelativeStart(now, log, "g")).IsEqualTo(now);
    }

    /// <summary>Independent agreeing followers bound each new expiration to the same reference instant.</summary>
    /// <param name="skew">Leader clock offset in seconds.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(-60)]
    [Arguments(60)]
    public async Task MajorityPinsRelativeDeadline(int skew, CancellationToken token)
    {
        var cache = new StubCache();
        var factory = Create(cache, skew, true, NullLogger.Instance);
        await cache.SetEntryAsync("seed", new CacheKey("cache", "existing"), Entry("old"), token);
        var set = factory.PrepareSet("set", "cache", "a", Expiring(), 1);
        var add = await factory.PrepareTryAddAsync("add", "cache", "b", Expiring(), 2, token);
        var touch = await factory.PrepareTouchAsync("touch", "cache", "existing", Lifetime, 3, token);
        var expected = Reference.Add(Lifetime).UtcTicks;
        _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(set.CanonicalPayload)?.ExpiresUtcTicks).IsEqualTo(expected);
        _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(add.CanonicalPayload)?.ExpiresUtcTicks).IsEqualTo(expected);
        _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(touch.CanonicalPayload)?.ExpiresUtcTicks).IsEqualTo(expected);
    }

    /// <summary>A quorum bound just past a millisecond cannot add one to PTTL or move the durable deadline earlier.</summary>
    /// <param name="elapsedTicks">Elapsed time between sending the probe and preparing the write.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(1)]
    [Arguments(9_999)]
    [Arguments(10_000)]
    [Arguments(10_001)]
    [Arguments(27_000)]
    public async Task TouchBoundsTtlBeforeQuorumStart(int elapsedTicks, CancellationToken token)
    {
        var clock = new FakeTimeProvider(Reference.AddTicks(-elapsedTicks));
        var quorum = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(2));
        var sent = clock.GetTimestamp();
        clock.Advance(TimeSpan.FromTicks(elapsedTicks));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = sent, ObservedUtcTicks = Reference.UtcTicks };
        quorum.Observe(1, in sample);
        var cache = new StubCache();
        await cache.SetEntryAsync("seed", new CacheKey("cache", "key"), Entry("value"), token);
        var factory = new ReplicaMutationFactory(cache, "g", 7, clock, NullLogger.Instance) { ExpiryQuorum = quorum };
        var ttl = TimeSpan.FromMinutes(1);
        var touch = await factory.PrepareTouchAsync("touch", "cache", "key", ttl, 2, token);
        var record = ReplicaLogCodec.DecodeBorrowed(touch.CanonicalPayload)!.Value;
        var start = Reference.UtcDateTime.AddTicks(elapsedTicks);
        var deadline = start.Add(ttl);
        _ = await Assert.That(record.DecidedUtcTicks).IsEqualTo(Reference.UtcTicks + elapsedTicks);
        _ = await Assert.That(record.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);

        var prefix = new RangeServingPrefix(RangeParticipantSetup.Image(RangeParticipantSetup.Source));
        var image = prefix.Image with
        {
            Applied = new HandoffLogPosition(2, 7),
            Receipts = [ReplicaOutcomeRecovery.OutcomeOf(in record, true)],
        };
        prefix = prefix.AfterMutation(image, image.Restore());
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("value"), expiresUtc: deadline)
        {
            ReplicaOrigin = new ReplicaEntryOrigin(image.Group, record.LogIndex),
        };
        var now = clock.GetUtcNow().UtcDateTime;
        var read = prefix.ForDeadlineRead(entry, now);
        _ = await Assert.That(read.RemainingAt(now)).IsEqualTo(ttl);
        _ = await Assert.That(prefix.ForDeadlineRead(entry, start.AddTicks(-1)).RemainingAt(start.AddTicks(-1))).IsEqualTo(ttl);
        _ = await Assert.That(read.RemainingAt(start.AddMilliseconds(1))).IsEqualTo(ttl - TimeSpan.FromMilliseconds(1));
        _ = await Assert.That(read.ExpiresUtc).IsEqualTo(deadline);
        _ = await Assert.That(ReplicaMutationDecisions.DecideExpire(read, deadline.AddTicks(-1))).IsNull();
        _ = await Assert.That(ReplicaMutationDecisions.DecideExpire(read, deadline)?.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
        await VerifyFastLeaderAsync(prefix, entry, now, ttl, token);
    }

    /// <summary>Two back-to-back reads agree on the absolute deadline even if the quorum start is still ahead.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task InitialReadsPreserveDeadline(CancellationToken token)
    {
        var clock = new FakeTimeProvider(Reference);
        var quorum = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(1));
        var sent = clock.GetTimestamp();
        clock.Advance(TimeSpan.FromMilliseconds(2));
        var now = clock.GetUtcNow().UtcDateTime;
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = sent, ObservedUtcTicks = now.Ticks };
        quorum.Observe(1, in sample);
        var start = quorum.RelativeStart(now, NullLogger.Instance, "g");
        var deadline = start + Lifetime;
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(1), expiresUtc: deadline).WithDecisionTime(start);
        var first = quorum.ObserveReadAsync(entry, clock, token);
        _ = await Assert.That(first.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(2));
        var reply = await first;
        var received = clock.GetUtcNow().UtcDateTime;
        var displayed = received + reply.RemainingAt(received);
        clock.Advance(TimeSpan.FromTicks(195));
        var second = await quorum.ObserveReadAsync(entry, clock, token);
        var next = clock.GetUtcNow().UtcDateTime;
        _ = await Assert.That(displayed).IsEqualTo(deadline);
        _ = await Assert.That(next + second.RemainingAt(next)).IsEqualTo(displayed);
        _ = await Assert.That(second.ExpiresUtc).IsEqualTo(deadline);
    }

    /// <summary>A single skewed leader cannot change the TTL reported by the group.</summary>
    /// <param name="skew">Leader UTC offset in seconds.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(240)]
    [Arguments(-240)]
    public async Task LiveEntryUsesVotingTime(int skew, CancellationToken token)
    {
        var clock = new FakeTimeProvider(Reference.AddSeconds(skew));
        var quorum = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(1));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = Reference.UtcTicks };
        quorum.Observe(1, in sample);
        quorum.Observe(2, in sample);
        var ttl = TimeSpan.FromMinutes(10);
        var deadline = Reference.UtcDateTime + ttl;
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(1), expiresUtc: deadline);
        var read = await quorum.ObserveReadAsync(entry, clock, token);
        _ = await Assert.That(read.RemainingAt(clock.GetUtcNow().UtcDateTime)).IsEqualTo(ttl);
        _ = await Assert.That(read.ExpiresUtc).IsEqualTo(deadline);
    }

    /// <summary>A side-of-deadline vote alone cannot justify a numerical lifetime.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WideClockIntervalRefusesDuration(CancellationToken token)
    {
        var clock = new FakeTimeProvider(Reference.AddSeconds(240));
        var quorum = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(1));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = Reference.UtcTicks };
        quorum.Observe(1, in sample);
        var deadline = Reference.UtcDateTime.AddMinutes(10);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(1), expiresUtc: deadline);
        quorum.RequireAgreement(deadline, clock.GetUtcNow().UtcDateTime);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            quorum.ObserveReadAsync(entry, clock, token).AsTask(), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ExpirationPendingDetail));
    }

    /// <summary>A timer completing cannot extend a vote's lifetime.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FutureStartRechecksFreshness(CancellationToken token)
    {
        var clock = new FakeTimeProvider(Reference);
        var quorum = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(1));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = Reference.UtcTicks };
        quorum.Observe(1, in sample);
        var deadline = Reference.UtcDateTime + Lifetime;
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(1), expiresUtc: deadline).WithDecisionTime(Reference.UtcDateTime.AddTicks(1));
        var pending = quorum.ObserveReadAsync(entry, clock, token).AsTask();
        _ = await Assert.That(pending.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(1).Add(TimeSpan.FromTicks(1)));
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(error.Message).IsEqualTo(ServerOpContract.ExpirationPendingDetail);
    }

    /// <summary>After a local UTC discontinuity, only a new request can supply the missing vote.</summary>
    /// <param name="step">Wall-clock adjustment while elapsed time remains stopped.</param>
    [Test]
    [Arguments(240)]
    [Arguments(-240)]
    public async Task StepInvalidatesPendingVotes(int step)
    {
        var clock = new PausedClock();
        var quorum = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(1));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = Reference.UtcTicks };
        var deadline = Reference.UtcDateTime.AddMinutes(10);
        quorum.Observe(1, in sample);
        quorum.RequireAgreement(deadline, Reference.UtcDateTime);
        clock.Adjustment = step;
        quorum.Observe(2, in sample);
        var now = clock.GetUtcNow().UtcDateTime;
        var error = NodeExceptionAssert.For<ServerCallException>().Throws(
            (quorum, deadline, now),
            static state => state.quorum.RequireAgreement(state.deadline, state.now));
        _ = await Assert.That(error.Message).IsEqualTo(ServerOpContract.ExpirationPendingDetail);
        clock.Stamp++;
        var fresh = sample with { SentTimestamp = clock.GetTimestamp() };
        quorum.Observe(2, in fresh);
        quorum.RequireAgreement(deadline, now);
    }

    /// <summary>A future decision cannot reduce the TTL of another key or a version from a different group.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task TtlFloorBelongsToOneVersion(CancellationToken token)
    {
        var cache = new StubCache();
        await cache.SetEntryAsync("seed", new CacheKey("cache", "key"), Entry("value"), token);
        var factory = Create(cache, -1, true, NullLogger.Instance);
        var touch = await factory.PrepareTouchAsync("touch", "cache", "key", Lifetime, 2, token);
        var record = ReplicaLogCodec.DecodeBorrowed(touch.CanonicalPayload)!.Value;
        var image = RangeParticipantSetup.Image(RangeParticipantSetup.Source) with
        {
            Applied = new HandoffLogPosition(3, 7),
            Receipts = [ReplicaOutcomeRecovery.OutcomeOf(in record, true)],
        };
        var prefix = new RangeServingPrefix(image);
        var now = Reference.UtcDateTime.AddSeconds(-1);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("value"), expiresUtc: Reference.UtcDateTime + Lifetime);
        var neighbor = entry.WithReplicaOrigin(new ReplicaEntryOrigin(image.Group, 3));
        var other = entry.WithReplicaOrigin(new ReplicaEntryOrigin(RangeParticipantSetup.Target.GroupId, 2));
        _ = await Assert.That(prefix.ForDeadlineRead(neighbor, now)).IsSameReferenceAs(neighbor);
        _ = await Assert.That(prefix.ForDeadlineRead(other, now)).IsSameReferenceAs(other);
    }

    private static async Task VerifyFastLeaderAsync(
        RangeServingPrefix prefix,
        NodeCacheEntry<StoredValue> entry,
        DateTime now,
        TimeSpan ttl,
        CancellationToken token)
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(now.AddSeconds(10)));
        var quorum = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(1));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = now.Ticks };
        quorum.Observe(1, in sample);
        quorum.Observe(2, in sample);
        var pending = quorum.ObserveReadAsync(entry, clock, token, prefix);
        _ = await Assert.That(pending.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(3));
        var reply = await pending;
        _ = await Assert.That(reply.RemainingAt(clock.GetUtcNow().UtcDateTime)).IsLessThanOrEqualTo(ttl);
        _ = await Assert.That(reply.ExpiresUtc).IsEqualTo(entry.ExpiresUtc);
    }

    private static ReplicaMutationFactory Create(StubCache cache, int skew, bool both, IServerLogger log)
    {
        var clock = new FakeTimeProvider(Reference.AddSeconds(skew));
        var guard = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(2));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = Reference.UtcTicks };
        guard.Observe(1, in sample);
        if (both)
            guard.Observe(2, in sample);

        return new ReplicaMutationFactory(cache, "g", 7, clock, log) { ExpiryQuorum = guard };
    }

    private static NodeCacheEntry<StoredValue> Expiring() => new() { Value = StoredValue.FromText("value"), Expiration = Lifetime };

    private sealed class PausedClock : TimeProvider
    {
        internal int Adjustment { get; set; }

        internal long Stamp { get; set; } = 1;

        public override long GetTimestamp() => Stamp;

        public override DateTimeOffset GetUtcNow() => Reference.AddSeconds(Adjustment);
    }
}
