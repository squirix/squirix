using System;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Checks the evidence used by cluster management.</summary>
[Immutable]
public sealed class ClusterObservationTests : ServerUnitTestBase
{
    private static readonly ElectionTimerOptions Options = new() { ElectionTimeout = TimeSpan.FromMilliseconds(500), JitterSeed = 7UL };

    /// <summary>Election grace and stale voter contacts do not establish an observed majority.</summary>
    [Test]
    public async Task ObservationRequiresFreshMajorities()
    {
        var time = new ObservationClock();
        var state = new ReplicaGroupState(3, Options, time, 4);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2);
        var joint = new ReplicaVotingConfiguration(4, 0b0111, 0b1011);
        var record = new ReplicaVotingRecord(2, 2, ["a", "b", "c", "d"], in joint);
        state.Voting.UpdateVoting(record, 0);
        _ = await Assert.That(state.GrantAuthority(2)).IsTrue();
        _ = await Assert.That(state.Voting.Observe(record).Quorum).IsFalse();
        _ = state.RecordFollowerContact(2, 2, 2, record);
        _ = await Assert.That(state.Voting.Observe(record).Quorum).IsFalse();
        _ = state.RecordFollowerContact(3, 2, 2, record);
        _ = await Assert.That(state.Voting.Observe(record).Quorum).IsTrue();
        var observed = time.GetUtcNow();
        time.Advance(Options.ElectionTimeout);
        time.Offset = -TimeSpan.FromHours(1);
        _ = await Assert.That(time.GetUtcNow()).IsLessThan(observed);
        _ = await Assert.That(state.Voting.Observe(record).Quorum).IsFalse();
        var other = new ReplicaVotingRecord(3, 2, ["a", "b", "d"], ReplicaVotingConfiguration.Stable(3));
        _ = await Assert.That(state.Voting.Observe(other).Route.Served).IsFalse();
    }

    /// <summary>Followers report only an unexpired hint even before serving as leader themselves.</summary>
    [Test]
    public async Task FollowerHintExpires()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        var record = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], ReplicaVotingConfiguration.Stable(3));
        state.ObserveLeaderContact("b", 4);
        var (route, quorum) = state.Voting.Observe(record);
        _ = await Assert.That(quorum).IsFalse();
        _ = await Assert.That(route.Known).IsEqualTo(new LeaderRoute("b", 4));
        time.Advance(Options.ElectionTimeout);
        _ = await Assert.That(state.Voting.Observe(record).Route.HasLeader).IsFalse();
    }

    private sealed class ObservationClock : FakeTimeProvider
    {
        internal TimeSpan Offset { get; set; }

        public override long GetTimestamp() => base.GetUtcNow().UtcTicks;

        public override DateTimeOffset GetUtcNow() => base.GetUtcNow() + Offset;
    }
}
