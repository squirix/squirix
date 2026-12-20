using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class RangePlacementIntentTests
{
    [Test]
    public async Task ElectionTimeoutRequiresAQuorumConfirmedWinner(CancellationToken token)
    {
        var (state, genesis) = Create();
        var pending = Restore(Replay(state, genesis, new(state.Revision, Move)));
        var clock = new FakeTimeProvider();
        var driver = new RangeLeadershipDriver(clock);
        RangeLeadershipDriver.Observation? observation = null;
        int requests = 0;
        _ = await Assert.That(await driver.NextAsync(pending, Move, Probe, token)).IsNull();
        clock.Advance(TimeSpan.FromMinutes(1));
        _ = await Assert.That(await driver.NextAsync(pending, Move, Probe, token)).IsNull();
        observation = new("bravo", 2, 1);
        _ = await Assert.That(await driver.NextAsync(pending, Move, Probe, token)).IsNull();
        observation = new("alpha", 2, 1);
        var result = await driver.NextAsync(pending, Move, Probe, token);
        _ = await Assert.That(requests).IsEqualTo(1);
        var final = Restore(Replay(pending, genesis, result!.Intent!));
        _ = await Assert.That(final.Ranges!.Metadata.Placement.Leadership)
            .IsEqualTo(new RangeLeadershipOutcome(RangeLeadershipResult.TimedOut, "alpha", 2, 1));
        _ = await Assert.That(Authorized(final, 2)).IsFalse();

        Task<RangeLeadershipDriver.Observation?> Probe(CatalogCheckpoint _, RangePlacementIntent plan, bool request, CancellationToken ct)
        {
            if (request)
                requests++;
            return Task.FromResult(observation);
        }
    }

    [Test]
    [Arguments("bravo", true)]
    [Arguments("charlie", false)]
    [Arguments("alpha", false)]
    public async Task CoordinatorRecoveryRecordsTheActualWinner(string winner, bool desired, CancellationToken token)
    {
        var (state, genesis) = Create();
        var pending = Replay(state, genesis, new(state.Revision, Move));
        _ = await Assert.That(Authorized(pending, 2)).IsTrue();
        _ = await Assert.That(Authorized(pending, 3)).IsFalse();
        var clock = new FakeTimeProvider();
        var old = new RangeLeadershipDriver(clock);
        RangeLeadershipDriver.Observation observed = new("alpha", 2, 1);
        _ = await Assert.That(await old.NextAsync(pending, Move, Probe, token)).IsNull();
        var recovered = new RangeLeadershipDriver(clock);
        var restored = Restore(pending);
        observed = new(winner, 3, 2);
        _ = await Assert.That(await recovered.NextAsync(restored, Move, Probe, token)).IsNull();
        observed = new(winner, 3, 1);
        var result = await recovered.NextAsync(restored, Move, Probe, token);
        var completed = Restore(Replay(restored, genesis, result!.Intent!));
        var queue = completed.Ranges!.Metadata.Placement;
        _ = await Assert.That(queue.Pending).IsNull();
        _ = await Assert.That(queue.Leadership).IsEqualTo(new RangeLeadershipOutcome(
            desired ? RangeLeadershipResult.Elected : RangeLeadershipResult.DifferentWinner, winner, 3, 1));
        _ = await Assert.That(Authorized(completed, 2)).IsFalse();
        _ = await Assert.That(await old.NextAsync(completed, Move, Probe, token)).IsNull();

        Task<RangeLeadershipDriver.Observation?> Probe(CatalogCheckpoint _, RangePlacementIntent plan, bool request, CancellationToken ct) =>
            Task.FromResult<RangeLeadershipDriver.Observation?>(observed);
    }

    [Test]
    public async Task ElectionProbeRejectsReplaysAndMalformedFrames()
    {
        var (state, genesis) = Create();
        var pending = Replay(state, genesis, new(state.Revision, Move));
        var probe = new RangeLeadershipFrame
        {
            Cluster = pending.ClusterId, Intent = Move.Id, Probe = Guid.NewGuid(), Revision = pending.Revision,
            Configuration = 1, RequestElection = true,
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
        _ = await Assert.That(() => RangeLeadershipFrame.Parser.ParseFrom([.. bytes, 0])).Throws<InvalidDataException>();
    }

    [Test]
    public async Task RetryStaysBoundToOneTermAndStopsWhenPaused(CancellationToken token)
    {
        var (state, genesis) = Create();
        var pending = Replay(state, genesis, new(state.Revision, Move));
        var clock = new FakeTimeProvider();
        var driver = new RangeLeadershipDriver(clock);
        int offers = 0;
        _ = await Assert.That(await driver.NextAsync(pending, Move, Probe, token)).IsNull();
        clock.Advance(TimeSpan.FromMilliseconds(999));
        _ = await Assert.That(await driver.NextAsync(pending, Move, Probe, token)).IsNull();
        _ = await Assert.That(offers).IsEqualTo(1);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        _ = await Assert.That(await driver.NextAsync(pending, Move, Probe, token)).IsNull();
        _ = await Assert.That(offers).IsEqualTo(2);
        var paused = WithPolicy(pending, pending.Ranges!.Metadata.Policy with { Paused = true });
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(Authorized(paused, 2)).IsFalse();
        var result = await driver.NextAsync(paused, Move, Probe, token);
        _ = await Assert.That(offers).IsEqualTo(2);
        _ = await Assert.That(result!.Intent!.Leadership!.Result).IsEqualTo(RangeLeadershipResult.Withdrawn);

        Task<RangeLeadershipDriver.Observation?> Probe(CatalogCheckpoint snapshot, RangePlacementIntent plan, bool request, CancellationToken ct)
        {
            if (request)
                offers++;
            return Task.FromResult<RangeLeadershipDriver.Observation?>(offers < 2 ? null : new("alpha", 2, 1));
        }
    }

    [Test]
    public async Task PendingLeadershipPreventsConflictingDrainAndReservation()
    {
        var (state, genesis) = Create();
        var pending = Replay(state, genesis, new(state.Revision, Move));
        var drain = new RangeCatalogCommand(RangeCatalogAction.Drain, pending.Revision, Group: Group);
        _ = await Assert.That(RangeDecisionLedger.Apply(pending, drain, pending.Revision + 1, 2)).IsEqualTo(pending);
        _ = await Assert.That(() => RangeGroupLifecycle.Drain(pending, Group, pending.Revision, pending.Revision + 1))
            .Throws<InvalidDataException>();

        var parent = pending.Ranges!.Routes[0];
        var split = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [parent],
            [parent with { Id = Guid.NewGuid(), End = 10, Epoch = 2 }, parent with { Id = Guid.NewGuid(), Start = 10, Epoch = 2 }]);
        var reserve = new RangeCatalogCommand(RangeCatalogAction.Reserve, pending.Revision, split);
        _ = await Assert.That(RangeDecisionLedger.Apply(pending, reserve, pending.Revision + 1, 2)).IsEqualTo(pending);
        var after = Replay(pending, genesis, new(pending.Revision, Move, Complete: true, Leadership: Winner));
        var resumed = RangeDecisionLedger.Apply(after, reserve with { ExpectedRevision = after.Revision }, after.Revision + 1, 3);
        _ = await Assert.That(resumed.Ranges!.Metadata.Decisions.Length).IsEqualTo(1);
    }

    private static bool Authorized(CatalogCheckpoint state, ulong term) =>
        RangeLeadershipDriver.Authorize(state, Move.Group.ToString("N"), "alpha", "bravo", term, Move.Id);
}
