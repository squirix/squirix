using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Node.Services;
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
    private static readonly DateTimeOffset Reference = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(30);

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

    /// <summary>Without two compatible clock samples the relative write fails before mutation and a timeless write remains possible.</summary>
    [Test]
    public async Task ConflictingClocksRefuseOnlyRelativeWrite()
    {
        var cache = new StubCache();
        var log = new EventRecordingLogger();
        var factory = Create(cache, -60, false, log);
        var refusal = NodeExceptionAssert.For<ServerCallException>().Throws(
            factory, static current => _ = current.PrepareSet("ttl", "cache", "a", Expiring(), 1));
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
        var refusal = NodeExceptionAssert.For<ServerCallException>().Throws(
            (guard, now, log), static state => _ = state.guard.RelativeStart(state.now, state.log, "g"));
        _ = await Assert.That(refusal.RefusedBeforeAppend).IsTrue();
        _ = await Assert.That(log.FindMessage(4089)).Contains("missingMask=4 staleMask=2");
        var fresh = sample with { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = now.Ticks };
        guard.Observe(1, in fresh);
        _ = await Assert.That(guard.RelativeStart(now, log, "g")).IsEqualTo(now);
    }

    private static NodeCacheEntry<StoredValue> Expiring() => new() { Value = StoredValue.FromText("value"), Expiration = Lifetime };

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
}
