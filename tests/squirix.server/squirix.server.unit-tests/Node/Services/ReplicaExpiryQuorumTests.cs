using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks expiry decisions against independent voter observations and bounded sample age.</summary>
public sealed class ReplicaExpiryQuorumTests : ServerUnitTestBase
{
    private const ulong Term = 7;
    private static readonly DateTime Deadline = new(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(2);

    /// <summary>Neither a fast leader nor a slow leader can decide against the peer majority.</summary>
    /// <param name="replicas">Size of the voting group.</param>
    /// <param name="ahead">Whether the leader sees the deadline before its followers.</param>
    [Test]
    [Arguments(3, true)]
    [Arguments(3, false)]
    [Arguments(5, true)]
    [Arguments(5, false)]
    public async Task RequiresMatchingMajority(int replicas, bool ahead)
    {
        var timer = new FakeTimeProvider();
        var guard = new ReplicaExpiryQuorum(Term, ReplicaVotingConfiguration.Stable(replicas), 0, timer, Lifetime);
        var before = Deadline.AddSeconds(-1);
        var leader = ahead ? Deadline : before;
        var others = ahead ? before : Deadline;
        guard.RequireAgreement(null, leader);
        await RefusedAsync(guard, leader);
        for (var slot = 1; slot < replicas; slot++)
            guard.Observe(slot, Sample(timer, others));

        await RefusedAsync(guard, leader);
        timer.Advance(TimeSpan.FromMilliseconds(1));
        for (var slot = 1; slot <= replicas / 2; slot++)
        {
            await RefusedAsync(guard, leader);
            guard.Observe(slot, Sample(timer, leader));
        }

        guard.RequireAgreement(Deadline, leader);
    }

    /// <summary>New and old voter sets must separately confirm the decision. A learner and repeated replies add no votes.</summary>
    /// <param name="first">Exclusive voter of the first majority to report agreement.</param>
    [Test]
    [Arguments(2)]
    [Arguments(3)]
    public async Task JointRequiresBothMajorities(int first)
    {
        var timer = new FakeTimeProvider();
        var voting = new ReplicaVotingConfiguration(5, 0b0_0111, 0b0_1011);
        var guard = new ReplicaExpiryQuorum(Term, in voting, 0, timer, Lifetime);
        var vote = Sample(timer, Deadline);
        guard.Observe(4, in vote);
        guard.Observe(first, in vote);
        guard.Observe(first, in vote);
        await RefusedAsync(guard, Deadline);
        guard.Observe(first == 2 ? 3 : 2, in vote);
        guard.RequireAgreement(Deadline, Deadline);
    }

    /// <summary>Wrong terms, unknown slots, missing timestamps and malformed UTC samples cannot authorize deletion.</summary>
    [Test]
    public async Task InvalidSamplesDoNotVote()
    {
        var timer = new FakeTimeProvider();
        var guard = new ReplicaExpiryQuorum(Term, ReplicaVotingConfiguration.Stable(3), 0, timer, Lifetime);
        var vote = Sample(timer, Deadline);
        guard.Observe(0, in vote);
        guard.Observe(-1, in vote);
        guard.Observe(3, in vote);
        guard.Observe(65, in vote);
        guard.Observe(1, vote with { CurrentTerm = Term - 1 });
        guard.Observe(1, vote with { CurrentTerm = Term + 1 });
        guard.Observe(1, vote with { Success = false });
        guard.Observe(1, vote with { SentTimestamp = 0 });
        guard.Observe(1, vote with { SentTimestamp = timer.GetTimestamp() + 1 });
        guard.Observe(1, vote with { ObservedUtcTicks = DateTime.MaxValue.Ticks + 1 });
        await RefusedAsync(guard, Deadline);
        guard.Observe(2, vote with { ObservedUtcTicks = 0 });
        guard.Observe(2, vote with { ObservedUtcTicks = -1 });
        await RefusedAsync(guard, Deadline.AddSeconds(-1));
    }

    /// <summary>A follower's observation could already be past the deadline by the time its response arrives.</summary>
    [Test]
    public async Task RoundTripCanStraddleDeadline()
    {
        var timer = new FakeTimeProvider();
        var guard = new ReplicaExpiryQuorum(Term, ReplicaVotingConfiguration.Stable(3), 0, timer, Lifetime);
        var before = Deadline.AddMilliseconds(-50);
        var delayed = Sample(timer, before);
        timer.Advance(TimeSpan.FromMilliseconds(60));
        guard.Observe(1, in delayed);
        await RefusedAsync(guard, before);
        await RefusedAsync(guard, Deadline);
        guard.Observe(2, Sample(timer, before));
        guard.RequireAgreement(Deadline, before);
    }

    /// <summary>Age starts at send. Delivery cannot renew the lease or let an old observation authorize a delete.</summary>
    [Test]
    public async Task OldSampleCannotAuthorizeExpiry()
    {
        var timer = new FakeTimeProvider();
        var guard = new ReplicaExpiryQuorum(Term, ReplicaVotingConfiguration.Stable(3), 0, timer, Lifetime);
        var old = Sample(timer, Deadline);
        guard.Observe(1, in old);
        guard.RequireAgreement(Deadline, Deadline);
        timer.Advance(Lifetime + TimeSpan.FromMilliseconds(1));
        await RefusedAsync(guard, Deadline);
        guard.Observe(2, in old);
        await RefusedAsync(guard, Deadline);
        guard.Observe(1, Sample(timer, Deadline));
        guard.RequireAgreement(Deadline, Deadline);
    }

    /// <summary>The confirming reply supplies clock evidence before the reader can resume, including the first read in a new term.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReadConfirmationIncludesTimeVote(CancellationToken token)
    {
        var timer = new FakeTimeProvider();
        var guard = new ReplicaExpiryQuorum(Term, ReplicaVotingConfiguration.Stable(3), 0, timer, Lifetime);
        var rounds = new ReplicaReadIndexRound(Term, 3, 0) { ExpiryQuorum = guard };
        var before = rounds.Ticket();
        var pending = rounds.ConfirmAsync(9UL, static index => index, static _ => { }, token);
        rounds.Observe(before, 1, Sample(timer, Deadline));
        _ = await Assert.That(pending.IsCompleted).IsFalse();
        timer.Advance(TimeSpan.FromMilliseconds(1));
        rounds.Observe(rounds.Ticket(), 1, Sample(timer, Deadline.AddSeconds(-1)));
        _ = await Assert.That(await pending).IsEqualTo(9UL);
        guard.RequireAgreement(Deadline, Deadline.AddSeconds(-1));
        await RefusedAsync(guard, Deadline);
    }

    /// <summary>After a move only the original CAS token applies, and the new term must independently confirm expiration.</summary>
    /// <param name="replicas">Size of the new owner's voting group.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task MovedDeadlineRequiresFreshMajorityAfterElection(int replicas)
    {
        var source = new ReplicaEntryOrigin(Guid.NewGuid(), 7);
        var target = new ReplicaEntryOrigin(Guid.NewGuid(), 11);
        var original = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42), 3, Deadline).WithReplicaOrigin(in source);
        var moved = original.MoveToReplica(in target);
        var before = Deadline.AddSeconds(-1);
        var expected = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(43)) { ExpectedVersion = new ReplicaEntryVersion(source) };
        var wrong = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(44)) { ExpectedVersion = new ReplicaEntryVersion(target) };
        var valid = ReplicaMutationDecisions.DecideReplaceEntry(moved, expected, before);
        _ = await Assert.That(valid.Entry).IsNotNull();
        _ = await Assert.That(valid.ExpiresUtcTicks).IsEqualTo(Deadline.Ticks);
        _ = await Assert.That(ReplicaMutationDecisions.DecideReplaceEntry(moved, wrong, before).Entry).IsNull();

        var timer = new FakeTimeProvider();
        var guard = new ReplicaExpiryQuorum(Term + 1, ReplicaVotingConfiguration.Stable(replicas), 0, timer, Lifetime);
        for (var voter = 1; voter < replicas; voter++)
            guard.Observe(voter, Sample(timer, Deadline));
        await RefusedAsync(guard, Deadline);
        for (var voter = 1; voter <= replicas / 2; voter++)
        {
            await RefusedAsync(guard, Deadline);
            guard.Observe(voter, Sample(timer, Deadline) with { CurrentTerm = Term + 1 });
        }

        guard.RequireAgreement(moved.ExpiresUtc, Deadline);
        _ = await Assert.That(ReplicaMutationDecisions.DecideExpire(moved, Deadline)?.ExpiresUtcTicks).IsEqualTo(Deadline.Ticks);
        _ = await Assert.That(ReplicaMutationDecisions.DecideReplaceEntry(moved, expected, Deadline).Entry).IsNull();
    }

    private static FollowerLogAppendResult Sample(FakeTimeProvider timer, DateTime observed) =>
        new(true, string.Empty, Term, 42) { ObservedUtcTicks = observed.Ticks, SentTimestamp = timer.GetTimestamp() };

    private static async Task RefusedAsync(ReplicaExpiryQuorum guard, DateTime now)
    {
        var error = NodeExceptionAssert.For<ServerCallException>().Throws((guard, now), static state => state.guard.RequireAgreement(Deadline, state.now));
        _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ExpirationPendingDetail));
    }
}
