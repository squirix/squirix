using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>The election state of a group: contacts that keep a leader, higher terms that depose it, and the authority it may hold.</summary>
[Immutable]
public sealed class ReplicaGroupStateTests : ServerUnitTestBase
{
    private static readonly ElectionTimerOptions Options = new() { ElectionTimeout = TimeSpan.FromMilliseconds(500), JitterSeed = 7UL };

    /// <summary>Authority is granted only to the leader of the term, and stepping down clears it before anything else.</summary>
    [Test]
    public async Task AuthorityBelongsToLeaderOfTerm()
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        state.SetElectionDriven(true);
        var follower = state.GrantAuthority(1UL);
        _ = state.BecomeLeader(2UL);
        var otherTerm = state.GrantAuthority(3UL);
        var granted = state.GrantAuthority(2UL);
        var leading = state.HasRecentLeaderContact(Options.ElectionTimeout);

        state.BecomeFollower(2UL, false);

        _ = await Assert.That((follower, otherTerm, granted, leading)).IsEqualTo((false, false, true, true));
        _ = await Assert.That((state.Role, state.HasAuthority)).IsEqualTo((ReplicaGroupRole.Follower, false));
    }

    /// <summary>A contact of the same leader and term after silence names it again and wakes the route waiters.</summary>
    [Test]
    public async Task ContactRevivesSilentLeader()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.ObserveLeaderContact("n2", 4UL);
        time.Advance(Options.ElectionTimeout);
        var before = state.RouteChanged.Version;

        state.ObserveLeaderContact("n2", 4UL);

        _ = await Assert.That(state.RouteChanged.Version).IsGreaterThan(before);
        _ = await Assert.That(state.ReadRoute().Known).IsEqualTo(new LeaderRoute("n2", 4UL));
    }

    /// <summary>Granted votes postpone the own election but do not keep a silent leader named.</summary>
    [Test]
    public async Task GrantedVoteDoesNotKeepLeaderNamed()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.ObserveLeaderContact("n2", 4UL);
        time.Advance(Options.ElectionTimeout - TimeSpan.FromMilliseconds(1));

        state.ObserveGrantedVote();
        time.Advance(TimeSpan.FromMilliseconds(1));

        _ = await Assert.That(state.ReadRoute().Known).IsEqualTo(default);
    }

    /// <summary>A granted vote postpones the own election but does not count as a leader, so pre-votes are still answered.</summary>
    [Test]
    public async Task GrantedVotePostponesElectionOnly()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);

        state.ObserveGrantedVote();

        _ = await Assert.That(state.ElectionResetTimestamp()).IsEqualTo(time.GetTimestamp());
        _ = await Assert.That(state.HasRecentLeaderContact(Options.ElectionTimeout)).IsFalse();
    }

    /// <summary>A live contact of a higher term that names no leader deposes the known leader of the older term.</summary>
    [Test]
    public async Task HigherTermContactForgetsLeader()
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        state.ObserveLeaderContact("n2", 4UL);
        var before = state.RouteChanged.Version;

        state.ObserveLeaderContact(null, 5UL);

        _ = await Assert.That(state.ReadRoute().Known).IsEqualTo(default);
        _ = await Assert.That(state.RouteChanged.Version).IsGreaterThan(before);
        _ = await Assert.That(state.HasRecentLeaderContact(Options.ElectionTimeout)).IsTrue();
    }

    /// <summary>A higher term from any source revokes the authority of a leader at once, before its driver even wakes.</summary>
    [Test]
    public async Task HigherTermRevokesAuthorityAtOnce()
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);
        var granted = state.GrantAuthority(2UL);

        state.RecordFollowerReply(1, new FollowerLogAppendResult(false, RefusalCodes.StaleTerm, 3UL, 0UL));

        _ = await Assert.That(granted).IsTrue();
        _ = await Assert.That((state.Role, state.HasAuthority)).IsEqualTo((ReplicaGroupRole.Leader, false));
        _ = await Assert.That(state.HasRecentLeaderContact(Options.ElectionTimeout)).IsFalse();
    }

    /// <summary>A term above the driver's wakes the driver at once and keeps the leader from gaining authority in its own term.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HigherTermWakesDriverAndBlocksAuthority(CancellationToken cancellationToken)
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);

        state.ObserveHigherTerm(3UL);

        _ = await Assert.That(await state.WaitAsync(TimeSpan.Zero, cancellationToken)).IsEqualTo(TimedWaitResult.Signaled);
        _ = await Assert.That(state.GrantAuthority(2UL)).IsFalse();
        _ = await Assert.That((state.Role, state.HasAuthority)).IsEqualTo((ReplicaGroupRole.Leader, false));
    }

    /// <summary>Without a driver a higher term is recorded but wakes nothing, and the group stays a follower.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HigherTermWithoutDriverWakesNothing(CancellationToken cancellationToken)
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());

        state.ObserveHigherTerm(3UL);

        _ = await Assert.That(await state.WaitAsync(TimeSpan.Zero, cancellationToken)).IsEqualTo(TimedWaitResult.TimedOut);
        _ = await Assert.That((state.Role, state.HighestObservedTerm)).IsEqualTo((ReplicaGroupRole.Follower, 3UL));
    }

    /// <summary>Maintaining authority requires both voting majorities and discards contacts from earlier configurations.</summary>
    [Test]
    public async Task JointContactRequiresBothVoterSets()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time, 5);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2);
        var stable = ReplicaVotingConfiguration.Stable(3);
        var prior = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], in stable);
        state.Voting.UpdateVoting(prior, 0);
        _ = await Assert.That(state.GrantAuthority(2)).IsTrue();

        var joint = new ReplicaVotingConfiguration(5, 0b00111, 0b01011);
        var proposed = new ReplicaVotingRecord(2, 2, ["a", "b", "c", "d", "e"], in joint);
        state.Voting.UpdateVoting(proposed, 0);
        time.Advance(Options.ElectionTimeout);

        _ = await Assert.That(state.HasAuthority).IsFalse();
        _ = await Assert.That(state.RecordFollowerContact(1, 2, 2, prior)).IsFalse();
        _ = await Assert.That(state.RecordFollowerContact(2, 2, 2, proposed)).IsTrue();
        _ = await Assert.That(state.RecordFollowerContact(4, 2, 2, proposed)).IsFalse();
        _ = await Assert.That(state.HasQuorumContact(0, Options.ElectionTimeout)).IsFalse();
        _ = await Assert.That(state.RecordFollowerContact(3, 2, 2, proposed)).IsTrue();
        _ = await Assert.That(state.HasQuorumContact(0, Options.ElectionTimeout)).IsTrue();
    }

    /// <summary>A leader contact counts as live for one election timeout and names the leader; then it expires and the leader is no longer named.</summary>
    [Test]
    public async Task LeaderContactExpiresAfterElectionTimeout()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);

        state.ObserveLeaderContact("n2", 4UL);
        time.Advance(TimeSpan.FromMilliseconds(499));
        var live = state.HasRecentLeaderContact(Options.ElectionTimeout);
        var named = state.ReadRoute().Known;
        time.Advance(TimeSpan.FromMilliseconds(1));

        _ = await Assert.That(live).IsTrue();
        _ = await Assert.That(named).IsEqualTo(new LeaderRoute("n2", 4UL));
        _ = await Assert.That(state.HasRecentLeaderContact(Options.ElectionTimeout)).IsFalse();
        _ = await Assert.That((state.ReadRoute().Known, state.HighestObservedTerm)).IsEqualTo((default, 4UL));
    }

    /// <summary>A contact of the leader while its route is live changes nothing and publishes nothing.</summary>
    [Test]
    public async Task LiveContactDoesNotPublish()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.ObserveLeaderContact("n2", 4UL);
        time.Advance(Options.ElectionTimeout - TimeSpan.FromMilliseconds(1));
        var before = state.RouteChanged.Version;

        state.ObserveLeaderContact("n2", 4UL);

        _ = await Assert.That(state.RouteChanged.Version).IsEqualTo(before);
    }

    /// <summary>After a higher-term contact forgot the leader, a named contact in that term names its leader again, the same node included.</summary>
    /// <param name="leader">The node the later contact names.</param>
    [Test]
    [Arguments("n2")]
    [Arguments("n3")]
    public async Task NamedContactAfterForgetNamesLeader(string leader)
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        state.ObserveLeaderContact("n2", 4UL);
        state.ObserveLeaderContact(null, 5UL);
        var before = state.RouteChanged.Version;

        state.ObserveLeaderContact(leader, 5UL);

        _ = await Assert.That(state.ReadRoute().Known).IsEqualTo(new LeaderRoute(leader, 5UL));
        _ = await Assert.That(state.RouteChanged.Version).IsGreaterThan(before);
    }

    /// <summary>
    /// A follower answer from its log counts as contact, a not-ready log included; a refusal before the log does not, though its term is
    /// still observed.
    /// </summary>
    [Test]
    public async Task OnlyLogAnswersCountAsContact()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);
        time.Advance(Options.ElectionTimeout);

        state.RecordFollowerReply(1, new FollowerLogAppendResult(false, RefusalCodes.TopologyMismatch, 0UL, 0UL));
        var mismatched = state.HasQuorumContact(0, Options.ElectionTimeout);
        state.RecordFollowerReply(2, new FollowerLogAppendResult(false, RefusalCodes.NotMember, 1UL, 0UL));
        state.RecordFollowerReply(1, new FollowerLogAppendResult(false, RefusalCodes.NotReady, 2UL, 0UL));

        _ = await Assert.That(mismatched).IsFalse();
        _ = await Assert.That(state.HasQuorumContact(0, Options.ElectionTimeout)).IsTrue();
        _ = await Assert.That(state.HighestObservedTerm).IsEqualTo(2UL);
    }

    /// <summary>
    /// A new leader keeps its quorum for one window; after it, only followers that answered within the window count, and a reply of a
    /// higher term is no contact.
    /// </summary>
    [Test]
    public async Task QuorumContactNeedsRecentMajority()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);
        var fresh = state.HasQuorumContact(0, Options.ElectionTimeout);
        time.Advance(Options.ElectionTimeout);
        var silent = state.HasQuorumContact(0, Options.ElectionTimeout);

        _ = state.RecordFollowerContact(2, 3UL);
        var deposing = state.HasQuorumContact(0, Options.ElectionTimeout);
        _ = state.RecordFollowerContact(1, 2UL);

        _ = await Assert.That((fresh, silent, deposing)).IsEqualTo((true, false, false));
        _ = await Assert.That(state.HasQuorumContact(0, Options.ElectionTimeout)).IsTrue();
        _ = await Assert.That(state.HighestObservedTerm).IsEqualTo(3UL);
    }

    /// <summary>The quorum grace restarts only for the leader of the term while it has no authority yet.</summary>
    [Test]
    public async Task QuorumGraceRestartsWithoutAuthorityOnly()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);
        time.Advance(Options.ElectionTimeout);
        state.RestartQuorumGrace(3UL);
        var otherTerm = state.HasQuorumContact(0, Options.ElectionTimeout);
        state.RestartQuorumGrace(2UL);
        var restarted = state.HasQuorumContact(0, Options.ElectionTimeout);

        _ = state.GrantAuthority(2UL);
        time.Advance(Options.ElectionTimeout);
        state.RestartQuorumGrace(2UL);

        _ = await Assert.That((otherTerm, restarted)).IsEqualTo((false, true));
        _ = await Assert.That(state.HasQuorumContact(0, Options.ElectionTimeout)).IsFalse();
    }

    /// <summary>A leader is named one tick before the election timeout and not at it.</summary>
    [Test]
    public async Task SilentLeaderIsNotNamed()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.ObserveLeaderContact("n2", 4UL);

        time.Advance(Options.ElectionTimeout - TimeSpan.FromMilliseconds(1));
        var live = state.ReadRoute().Known;
        time.Advance(TimeSpan.FromMilliseconds(1));

        _ = await Assert.That(live).IsEqualTo(new LeaderRoute("n2", 4UL));
        _ = await Assert.That(state.ReadRoute().Known).IsEqualTo(default);
    }

    /// <summary>
    /// The status reads a leader's majority contact from its quorum check and a follower's from its leader contact, with the highest term
    /// seen.
    /// </summary>
    [Test]
    public async Task StatusReadsContactByRole()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.SetElectionDriven(true);
        state.ObserveLeaderContact("n2", 4UL);
        var following = state.ObserveStatus();
        time.Advance(Options.ElectionTimeout);
        var silent = state.ObserveStatus();

        _ = state.BecomeLeader(5UL);
        _ = state.GrantAuthority(5UL);
        var leading = state.ObserveStatus();
        time.Advance(Options.ElectionTimeout);
        var deposed = state.ObserveStatus();

        _ = await Assert.That(following).IsEqualTo((ReplicaGroupRole.Follower, false, true, 4UL));
        _ = await Assert.That(silent).IsEqualTo((ReplicaGroupRole.Follower, false, false, 4UL));
        _ = await Assert.That(leading).IsEqualTo((ReplicaGroupRole.Leader, true, true, 5UL));
        _ = await Assert.That(deposed).IsEqualTo((ReplicaGroupRole.Leader, true, false, 5UL));
    }

    /// <summary>Once the driver stopped, a step that finishes late can neither lead nor gain authority.</summary>
    [Test]
    public async Task StoppedDriverCannotLead()
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        state.SetElectionDriven(true);
        var led = state.BecomeLeader(2UL);
        state.SetElectionDriven(false);

        var authorized = state.GrantAuthority(2UL);
        var ledAgain = state.BecomeLeader(3UL);

        _ = await Assert.That((led, authorized, ledAgain)).IsEqualTo((true, false, false));
        _ = await Assert.That((state.Role, state.HasAuthority)).IsEqualTo((ReplicaGroupRole.Follower, false));
    }

    /// <summary>A contact that names no leader but comes in the term of a silent leader revives its route and wakes the waiters.</summary>
    [Test]
    public async Task UnnamedContactRevivesSilentLeader()
    {
        var time = new FakeTimeProvider();
        var state = new ReplicaGroupState(3, Options, time);
        state.ObserveLeaderContact("n2", 4UL);
        time.Advance(Options.ElectionTimeout);
        var before = state.RouteChanged.Version;

        state.ObserveLeaderContact(null, 4UL);

        _ = await Assert.That(state.RouteChanged.Version).IsGreaterThan(before);
        _ = await Assert.That(state.ReadRoute().Known).IsEqualTo(new LeaderRoute("n2", 4UL));
    }

    /// <summary>A contact of a higher term that names no leader publishes nothing when no leader is known.</summary>
    [Test]
    public async Task UnnamedContactWithoutLeaderIsQuiet()
    {
        var state = new ReplicaGroupState(3, Options, new FakeTimeProvider());
        var before = state.RouteChanged.Version;

        state.ObserveLeaderContact(null, 5UL);

        _ = await Assert.That(state.RouteChanged.Version).IsEqualTo(before);
        _ = await Assert.That(state.ReadRoute().Known).IsEqualTo(default);
    }
}
