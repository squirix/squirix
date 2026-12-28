using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaPipelineTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>A run of entries is appended to the owned log as one request and queued on every follower sender in log order.</summary>
public sealed class ReplicaGroupCommitRunTests : IsolatedStorageTestBase
{
    private const string GroupId = "n1";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>The fan-out serves every entry of the last run, and refuses one of an earlier run.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FanOutServesOnlyTheLastRun(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(Dir, cancellationToken);
        var routing = new FollowerLogRoutingGateway(followers);
        await using var registry = await OpenRegistryAsync(Path.Join(Dir, "owner"), cancellationToken);
        var pipeline = await CreatePipelineAsync(registry, routing, cancellationToken);
        try
        {
            var firstRun = new[] { Mutation(1), Mutation(2) };
            await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(firstRun), cancellationToken);
            _ = await Assert.That(await AcknowledgedIndexesAsync(pipeline, 1, firstRun, cancellationToken)).IsEqualTo("12");
            _ = await Assert.That(await AcknowledgedIndexesAsync(pipeline, 2, firstRun, cancellationToken)).IsEqualTo("12");
            var lastRun = new[] { Mutation(3), Mutation(4) };
            await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(lastRun), cancellationToken);

            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                FanOutAsync(pipeline, 1, Mutation(2), cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
            _ = await Assert.That(await AcknowledgedIndexesAsync(pipeline, 1, lastRun, cancellationToken)).IsEqualTo("34");
            _ = await Assert.That(await AcknowledgedIndexesAsync(pipeline, 2, lastRun, cancellationToken)).IsEqualTo("34");
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                FanOutAsync(pipeline, 3, lastRun[0], cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                FanOutAsync(pipeline, 1, Mutation(5), cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
        }
        finally
        {
            _ = await pipeline.CloseAsync();
        }
    }

    /// <summary>A run that is not dense never reaches the log.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NonDenseRunIsRefusedBeforeTheLog(CancellationToken cancellationToken)
    {
        var requests = new List<FollowerLogAppendRequest>();
        var pipeline = CreateLoggedPipeline(requests);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            AppendRunAsync(pipeline, [Mutation(1), Mutation(3)], cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(requests.Count).IsEqualTo(0);
    }

    /// <summary>A sender that refuses an entry of a run fails the rest of the run at once, while the other sender gets every entry and the pipeline moves past the run.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RefusedEntryFailsRestOfRunOnThatSender(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(Dir, cancellationToken);
        var routing = new FollowerLogRoutingGateway(followers);
        routing.ParkNext("n2");
        var pipeline = CreateSenderPipeline(routing, [2, 1024], static _ => new FollowerLogAppendResult(true, string.Empty, 0UL, 1UL));
        try
        {
            await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(Mutation(1)), cancellationToken);
            var firstLimited = FanOutAsync(pipeline, 1, Mutation(1), cancellationToken);
            var firstOpen = FanOutAsync(pipeline, 2, Mutation(1), cancellationToken);
            await routing.Parked.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            var run = new[] { Mutation(2), Mutation(3), Mutation(4), Mutation(5) };

            await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(run), cancellationToken);

            var limited = new List<Task<ReplicaDurableAcknowledgement>>();
            var open = new List<Task<ReplicaDurableAcknowledgement>>();
            var states = string.Empty;
            foreach (var entry in run)
            {
                var onLimited = FanOutAsync(pipeline, 1, entry, cancellationToken);
                var onOpen = FanOutAsync(pipeline, 2, entry, cancellationToken);
                limited.Add(onLimited);
                open.Add(onOpen);
                states = $"{states}{(onLimited.IsFaulted ? 'F' : 'W')}{(onOpen.IsFaulted ? 'F' : 'W')},";
            }

            _ = await Assert.That(states).IsEqualTo("WW,WW,FW,FW,");
            _ = await Assert.That(pipeline.NextLogIndex).IsEqualTo(6UL);
            routing.Release();
            _ = await Assert.That((await firstLimited.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).LogIndex).IsEqualTo(1UL);
            _ = await Assert.That((await firstOpen.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).LogIndex).IsEqualTo(1UL);
            for (var i = 0; i < run.Length; i++)
            {
                if (i < 2)
                    _ = await Assert.That((await limited[i].WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).LogIndex).IsEqualTo(run[i].LogIndex);
                else
                    _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(limited[i], HangGuard, TimeProvider.System, cancellationToken);

                _ = await Assert.That((await open[i].WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).LogIndex).IsEqualTo(run[i].LogIndex);
            }
        }
        finally
        {
            routing.Release();
            _ = await pipeline.CloseAsync();
        }
    }

    /// <summary>A rejected run leaves the next index and the lookup of the last run as they were.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RejectedRunLeavesPipelineUnchanged(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(Dir, cancellationToken);
        var routing = new FollowerLogRoutingGateway(followers);
        var refuse = false;
        var pipeline = CreateSenderPipeline(
            routing,
            [1024],
            request => refuse
                ? new FollowerLogAppendResult(false, FollowerLogRefusal.LogMismatch, 0UL, 0UL)
                : new FollowerLogAppendResult(true, string.Empty, request.PrevLogIndex + ulong.CreateChecked(request.Entries.Count), 1UL));
        try
        {
            await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(Mutation(1)), cancellationToken);
            var undecodable = new PreparedReplicaMutation(
                new ReplicaOperationIdentity(GroupId, "client", "op-3", new byte[] { 1 }),
                1,
                3,
                new ReplicaMutationPayload(new byte[] { 0xFF }, new byte[] { 3 }, 4));

            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                AppendRunAsync(pipeline, [Mutation(2), Mutation(3, 2)], cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                AppendRunAsync(pipeline, [Mutation(2), undecodable], cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                AppendRunAsync(pipeline, [Mutation(3)], cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
            refuse = true;
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                AppendRunAsync(pipeline, [Mutation(2), Mutation(3)], cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);

            _ = await Assert.That(pipeline.NextLogIndex).IsEqualTo(2UL);
            var last = FanOutAsync(pipeline, 1, Mutation(1), cancellationToken);
            _ = await Assert.That(last.IsFaulted).IsFalse();
            _ = await Assert.That((await last.WaitAsync(HangGuard, TimeProvider.System, cancellationToken)).LogIndex).IsEqualTo(1UL);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
                FanOutAsync(pipeline, 1, Mutation(2), cancellationToken),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
        }
        finally
        {
            _ = await pipeline.CloseAsync();
        }
    }

    /// <summary>Every entry of a run is queued on every sender with its own predecessor: each follower answers each entry, and its requests chain without a gap.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RunEntriesKeepTheirPredecessor(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(Dir, cancellationToken);
        var routing = new FollowerLogRoutingGateway(followers);
        await using var registry = await OpenRegistryAsync(Path.Join(Dir, "owner"), cancellationToken);
        var pipeline = await CreatePipelineAsync(registry, routing, cancellationToken);
        try
        {
            var entries = new[] { Mutation(1), Mutation(2), Mutation(3) };

            await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(entries), cancellationToken);

            _ = await Assert.That(await AcknowledgedIndexesAsync(pipeline, 1, entries, cancellationToken)).IsEqualTo("123");
            _ = await Assert.That(await AcknowledgedIndexesAsync(pipeline, 2, entries, cancellationToken)).IsEqualTo("123");
            _ = await Assert.That(ChainedThrough(routing, "n2")).IsEqualTo(3UL);
            _ = await Assert.That(ChainedThrough(routing, "n3")).IsEqualTo(3UL);
        }
        finally
        {
            _ = await pipeline.CloseAsync();
        }
    }

    /// <summary>A run of entries goes to the owned log as one request that carries all of them in order and names the predecessor of the first.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RunIsOneLogRequestWithEveryEntry(CancellationToken cancellationToken)
    {
        var requests = new List<FollowerLogAppendRequest>();
        var pipeline = CreateLoggedPipeline(requests);

        await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>([Mutation(1), Mutation(2), Mutation(3)]), cancellationToken);

        _ = await Assert.That(requests.Count).IsEqualTo(1);
        var request = requests[0];
        _ = await Assert.That(request.Entries.Count).IsEqualTo(3);
        for (var i = 0; i < request.Entries.Count; i++)
            _ = await Assert.That(request.Entries[i].LogIndex).IsEqualTo(ulong.CreateChecked(i + 1));

        _ = await Assert.That((request.PrevLogIndex, request.PrevLogTerm)).IsEqualTo((0UL, 0UL));
        _ = await Assert.That(pipeline.NextLogIndex).IsEqualTo(4UL);
    }

    private static async Task<string> AcknowledgedIndexesAsync(
        ReplicaGroupCommitPipeline pipeline,
        int replicaIndex,
        PreparedReplicaMutation[] entries,
        CancellationToken cancellationToken)
    {
        var indexes = string.Empty;
        foreach (var entry in entries)
        {
            var acknowledgement = await FanOutAsync(pipeline, replicaIndex, entry, cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            indexes = $"{indexes}{acknowledgement.LogIndex}";
        }

        return indexes;
    }

    private static Task AppendRunAsync(ReplicaGroupCommitPipeline pipeline, PreparedReplicaMutation[] run, CancellationToken cancellationToken) =>
        pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(run), cancellationToken).AsTask();

    /// <summary>Walks the requests a follower received and returns the last index when each one names the last index of the one before as its predecessor.</summary>
    /// <param name="routing">The gateway that recorded the requests.</param>
    /// <param name="node">The follower.</param>
    /// <returns>The last index reached, or zero at the first request that does not chain.</returns>
    private static ulong ChainedThrough(FollowerLogRoutingGateway routing, string node)
    {
        var reached = 0UL;
        foreach (var arrival in routing.Arrivals)
        {
            if (!string.Equals(arrival.Node, node, StringComparison.Ordinal))
                continue;
            if (arrival.PrevLogIndex != reached)
                return 0UL;

            reached = arrival.LastIndex;
        }

        return reached;
    }

    private static ReplicaGroupCommitPipeline CreateLoggedPipeline(List<FollowerLogAppendRequest> requests)
    {
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.AppendLeaderAsync(Arg.Any<FollowerLogAppendRequest>(), Arg.Any<Action>(), Arg.Any<CancellationToken>()).ReturnsAsync((request, _, _) =>
        {
            requests.Add(request);
            return Task.FromResult(new FollowerLogAppendResult(true, string.Empty, request.PrevLogIndex + ulong.CreateChecked(request.Entries.Count), 1UL));
        });
        var status = default(FollowerLogStatus);
        var lagging = new ReplicaLaggingFollowers(GroupId, new ReplicaEligibility(3), new ReplicaRepairQueue(3), NullLogger.Instance);
        var applier = new ReplicaGroupApplier(new StubCache(), NullLogger.Instance);
        return new ReplicaGroupCommitPipeline(applier, log.Object, [], (GroupId, 0), lagging, in status, 1) { AllowEarlyReplication = true };
    }

    private static ReplicaGroupCommitPipeline CreateSenderPipeline(
        IReplicaRpcGateway gateway,
        int[] maxPendingEntries,
        Func<FollowerLogAppendRequest, FollowerLogAppendResult> answer)
    {
        var header = new ReplicaRpcHeader(GroupId, new byte[] { 9, 8, 7 }, 1, 1, GroupId, GroupId);
        var senders = new ReplicaFollowerSender[maxPendingEntries.Length];
        for (var i = 0; i < senders.Length; i++)
        {
            var limits = new ReplicaFollowerSenderLimits { MaxPendingEntries = maxPendingEntries[i] };
            senders[i] = new ReplicaFollowerSender(gateway, $"n{i + 2}", in header, 0, 0, HangGuard) { TimeProvider = TimeProvider.System, Limits = limits };
        }

        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.AppendLeaderAsync(Arg.Any<FollowerLogAppendRequest>(), Arg.Any<Action>(), Arg.Any<CancellationToken>())
               .ReturnsAsync((request, _, _) => Task.FromResult(answer(request)));
        _ = log.Readiness.Returns(FollowerLogReadiness.Ready);
        var status = default(FollowerLogStatus);
        var lagging = new ReplicaLaggingFollowers(GroupId, new ReplicaEligibility(3), new ReplicaRepairQueue(3), NullLogger.Instance);
        var applier = new ReplicaGroupApplier(new StubCache(), NullLogger.Instance);
        return new ReplicaGroupCommitPipeline(applier, log.Object, senders, (GroupId, 0), lagging, in status, 1) { AllowEarlyReplication = true };
    }

    private static Task<ReplicaDurableAcknowledgement> FanOutAsync(
        ReplicaGroupCommitPipeline pipeline,
        int replicaIndex,
        PreparedReplicaMutation mutation,
        CancellationToken cancellationToken) => pipeline.AppendFollowerAsync(replicaIndex, mutation, cancellationToken).AsTask();
}
