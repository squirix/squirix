using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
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
        var factory = Create(cache, skew, true);
        await cache.SetEntryAsync("seed", "cache", "existing", Entry("old"), token);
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
        var factory = Create(cache, -60, false);
        var refusal = NodeExceptionAssert.For<ServerCallException>().Throws(
            factory, static current => _ = current.PrepareSet("ttl", "cache", "a", Expiring(), 1));
        _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ExpirationPendingDetail));
        _ = await Assert.That(cache.Applied.IsEmpty).IsTrue();
        var stable = factory.PrepareSet("stable", "cache", "a", Entry("value"), 1);
        _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(stable.CanonicalPayload)?.ExpiresUtcTicks).IsEqualTo(0L);
    }

    private static NodeCacheEntry<StoredValue> Expiring() => new() { Value = StoredValue.FromText("value"), Expiration = Lifetime };

    private static ReplicaMutationFactory Create(StubCache cache, int skew, bool both)
    {
        var clock = new FakeTimeProvider(Reference.AddSeconds(skew));
        var guard = new ReplicaExpiryQuorum(7, ReplicaVotingConfiguration.Stable(3), 0, clock, TimeSpan.FromSeconds(2));
        var sample = new FollowerLogAppendResult(true, string.Empty, 7, 1) { SentTimestamp = clock.GetTimestamp(), ObservedUtcTicks = Reference.UtcTicks };
        guard.Observe(1, in sample);
        if (both)
            guard.Observe(2, in sample);

        return new ReplicaMutationFactory(cache, "g", 7, clock, NullLogger.Instance) { ExpiryQuorum = guard };
    }
}
