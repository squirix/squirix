using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class RangePlacementIntentTests
{
    /// <summary>Checks that pending leadership prevents conflicting drain and reservation.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task LeadershipBlocksDrainAndReservation()
    {
        var (state, genesis) = PlacementSetup.Create();
        var pending = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        var drain = new RangeCatalogCommand(RangeCatalogAction.Drain, pending.Revision, Group: Group);
        _ = await Assert.That(RangeDecisionLedger.Apply(pending, drain, pending.Revision + 1, 2)).IsEqualTo(pending);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(pending, static item => RangeGroupLifecycle.Drain(item, Group, item.Revision, item.Revision + 1));

        var parent = pending.Ranges!.Routes[0];
        var split = new RangeChange(
            Guid.NewGuid(),
            Guid.NewGuid(),
            1,
            1,
            [parent],
            [parent with { Id = Guid.NewGuid(), End = 10, Epoch = 2 }, parent with { Id = Guid.NewGuid(), Start = 10, Epoch = 2 }]);
        var reserve = new RangeCatalogCommand(RangeCatalogAction.Reserve, pending.Revision, split);
        _ = await Assert.That(RangeDecisionLedger.Apply(pending, reserve, pending.Revision + 1, 2)).IsEqualTo(pending);
        var after = PlacementSetup.Replay(pending, genesis, new RangePlacementIntentCommand(pending.Revision, Move, true, Leadership: Winner));
        var resumed = RangeDecisionLedger.Apply(after, reserve with { ExpectedRevision = after.Revision }, after.Revision + 1, 3);
        _ = await Assert.That(resumed.Ranges!.Metadata.Decisions.Length).IsEqualTo(1);
    }

    /// <summary>Checks that election probe rejects replays and malformed frames.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ProbeRejectsReplayAndMalformedFrames()
    {
        var (state, genesis) = PlacementSetup.Create();
        var pending = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        var probe = new RangeLeadershipFrame
        {
            Cluster = pending.ClusterId,
            Intent = Move.Id,
            Probe = Guid.NewGuid(),
            Revision = pending.Revision,
            Configuration = 1,
            RequestElection = true,
        };
        var request = RangeLeadershipFrame.Parser.ParseFrom(probe.ToByteArray());
        var reply = RangeLeadershipFrame.Parser.ParseFrom(request.Reply(3).ToByteArray());
        _ = await Assert.That(request.Find(pending)).IsEqualTo(Move);
        _ = await Assert.That(request.Find(state)).IsNull();
        _ = await Assert.That(reply.Find(pending)).IsNull();
        _ = await Assert.That(request.Matches(reply)).IsTrue();
        _ = await Assert.That(request.Matches(request)).IsFalse();
        var bytes = reply.ToByteArray();
        bytes[38] ^= 1;
        _ = await Assert.That(request.Matches(RangeLeadershipFrame.Parser.ParseFrom(bytes))).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static item => RangeLeadershipFrame.Parser.ParseFrom([.. item, 0]));
    }

    /// <summary>Checks that coordinator recovery records the actual winner.</summary>
    /// <param name="winner">Identity of the winning participant.</param>
    /// <param name="desired">Expected result of the operation.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments("bravo", true)]
    [Arguments("charlie", false)]
    [Arguments("alpha", false)]
    public async Task RecoveryRecordsActualWinner(string winner, bool desired, CancellationToken token)
    {
        var (state, genesis) = PlacementSetup.Create();
        var pending = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        _ = await Assert.That(LeadershipCheck.Authorized(pending, 2)).IsTrue();
        _ = await Assert.That(LeadershipCheck.Authorized(pending, 3)).IsFalse();
        var clock = new FakeTimeProvider();
        var old = new RangeLeadershipDriver(clock);
        RangeLeadershipDriver.Observation observed = new("alpha", 2, 1);
        _ = await Assert.That(await old.NextAsync(pending, Move, ProbeAsync, token)).IsNull();
        var recovered = new RangeLeadershipDriver(clock);
        var restored = PlacementSetup.Restore(pending);
        observed = new RangeLeadershipDriver.Observation(winner, 3, 2);
        _ = await Assert.That(await recovered.NextAsync(restored, Move, ProbeAsync, token)).IsNull();
        observed = new RangeLeadershipDriver.Observation(winner, 3, 1);
        var result = await recovered.NextAsync(restored, Move, ProbeAsync, token);
        var completed = PlacementSetup.Restore(PlacementSetup.Replay(restored, genesis, result!.Intent!));
        var queue = completed.Ranges!.Metadata.Placement;
        _ = await Assert.That(queue.Pending).IsNull();
        _ = await Assert.That(queue.Leadership)
                        .IsEqualTo(new RangeLeadershipOutcome(desired ? RangeLeadershipResult.Elected : RangeLeadershipResult.DifferentWinner, winner, 3, 1));
        _ = await Assert.That(LeadershipCheck.Authorized(completed, 2)).IsFalse();
        _ = await Assert.That(await old.NextAsync(completed, Move, ProbeAsync, token)).IsNull();
        return;

        Task<RangeLeadershipDriver.Observation?> ProbeAsync(CatalogCheckpoint snapshot, RangePlacementIntent plan, bool request, CancellationToken ct)
        {
            _ = snapshot;
            _ = plan;
            _ = ct;
            _ = request;
            return Task.FromResult<RangeLeadershipDriver.Observation?>(observed);
        }
    }

    /// <summary>Checks that retry stays bound to one term and stops when paused.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RetryStopsOnPauseOrTermChange(CancellationToken token)
    {
        var (state, genesis) = PlacementSetup.Create();
        var pending = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        var clock = new FakeTimeProvider();
        var driver = new RangeLeadershipDriver(clock);
        var offers = 0;
        _ = await Assert.That(await driver.NextAsync(pending, Move, ProbeAsync, token)).IsNull();
        clock.Advance(TimeSpan.FromMilliseconds(999));
        _ = await Assert.That(await driver.NextAsync(pending, Move, ProbeAsync, token)).IsNull();
        _ = await Assert.That(offers).IsEqualTo(1);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        _ = await Assert.That(await driver.NextAsync(pending, Move, ProbeAsync, token)).IsNull();
        _ = await Assert.That(offers).IsEqualTo(2);
        var paused = PlacementSetup.WithPolicy(pending, pending.Ranges!.Metadata.Policy with { Paused = true });
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(LeadershipCheck.Authorized(paused, 2)).IsFalse();
        var result = await driver.NextAsync(paused, Move, ProbeAsync, token);
        _ = await Assert.That(offers).IsEqualTo(2);
        _ = await Assert.That(result!.Intent!.Leadership!.Result).IsEqualTo(RangeLeadershipResult.Withdrawn);
        return;

        Task<RangeLeadershipDriver.Observation?> ProbeAsync(CatalogCheckpoint snapshot, RangePlacementIntent plan, bool request, CancellationToken ct)
        {
            _ = snapshot;
            _ = plan;
            _ = ct;
            if (request)
                offers++;
            return Task.FromResult<RangeLeadershipDriver.Observation?>(offers < 2 ? null : new RangeLeadershipDriver.Observation("alpha", 2, 1));
        }
    }

    /// <summary>Checks that election timeout requires A quorum confirmed winner.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task TimeoutRequiresQuorumConfirmedWinner(CancellationToken token)
    {
        var (state, genesis) = PlacementSetup.Create();
        var pending = PlacementSetup.Restore(PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move)));
        var clock = new FakeTimeProvider();
        var driver = new RangeLeadershipDriver(clock);
        RangeLeadershipDriver.Observation? observation = null;
        var requests = 0;
        _ = await Assert.That(await driver.NextAsync(pending, Move, ProbeAsync, token)).IsNull();
        clock.Advance(TimeSpan.FromMinutes(1));
        _ = await Assert.That(await driver.NextAsync(pending, Move, ProbeAsync, token)).IsNull();
        observation = new RangeLeadershipDriver.Observation("bravo", 2, 1);
        _ = await Assert.That(await driver.NextAsync(pending, Move, ProbeAsync, token)).IsNull();
        observation = new RangeLeadershipDriver.Observation("alpha", 2, 1);
        var result = await driver.NextAsync(pending, Move, ProbeAsync, token);
        _ = await Assert.That(requests).IsEqualTo(1);
        var final = PlacementSetup.Restore(PlacementSetup.Replay(pending, genesis, result!.Intent!));
        _ = await Assert.That(final.Ranges!.Metadata.Placement.Leadership).IsEqualTo(new RangeLeadershipOutcome(RangeLeadershipResult.TimedOut, "alpha", 2, 1));
        _ = await Assert.That(LeadershipCheck.Authorized(final, 2)).IsFalse();
        return;

        Task<RangeLeadershipDriver.Observation?> ProbeAsync(CatalogCheckpoint snapshot, RangePlacementIntent plan, bool request, CancellationToken ct)
        {
            _ = snapshot;
            _ = plan;
            _ = ct;
            if (request)
                requests++;
            return Task.FromResult(observation);
        }
    }

    private static class LeadershipCheck
    {
        internal static bool Authorized(CatalogCheckpoint state, ulong term) => RangeLeadershipDriver.Authorize(state, Move.Group.ToString("N"), "alpha", "bravo", term, Move.Id);
    }
}
