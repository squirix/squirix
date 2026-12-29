using System;
using System.Buffers;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Arrival order of concurrent leader appends at <see cref="ReplicaFollower" />.</summary>
public sealed class ReplicaFollowerOrderTests : ServerUnitTestBase
{
    private const string GroupId = "n1";

    private static readonly byte[] Fingerprint = [9, 8, 7];

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Appends queued behind a long gate holder are applied in arrival order instead of one being refused as a gap.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task QueuedAppendsKeepArrivalOrder(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-follower-order");
        using var hooks = new StallableFollowerLogFaultHooks();
        await SeededLogs.SeedGroupsAsync(dir, [GroupId], cancellationToken);
        await using var registry = new ReplicaGroupRegistry(dir, [GroupId], 1, Fingerprint, 1, NullLoggerFactory.Instance, new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, FaultHooks = hooks }) { ElectionClock = TimeProvider.System };
        await registry.OpenAsync(cancellationToken);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());

        hooks.StallNextFrameWrite();
        var first = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(1, 0), cancellationToken);
        try
        {
            await hooks.Entered.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
        }
        catch
        {
            hooks.Release();
            throw;
        }

        var second = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(2, 1), cancellationToken);
        var third = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(3, 2), cancellationToken);
        hooks.Release();

        var results = await Task.WhenAll(first, second, third).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That(results[0].Success).IsTrue();
        _ = await Assert.That(results[1].Success).IsTrue().Because($"second refused with '{results[1].RefusalCode}'");
        _ = await Assert.That(results[2].Success).IsTrue().Because($"third refused with '{results[2].RefusalCode}'");
        _ = await Assert.That(results[2].LastLogIndex).IsEqualTo(3UL);
    }

    /// <summary>Only the known leader of a validated in-flight write can extend contact before flush.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ContactDuringFlushRequiresSameAppend(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-follower-contact");
        using var hooks = new StallableFollowerLogFaultHooks();
        var clock = new FakeTimeProvider();
        await using var registry = await OpenFollowerAsync(dir, hooks, clock, token);
        var state = registry.StateFor(GroupId);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());
        var voters = ReplicaVotingConfiguration.Stable(3);
        var voting = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n3"], in voters);
        var other = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n4"], in voters);
        var first = await follower.AppendAsync(GroupId, Fingerprint, 1, VotingBatch(voting), token);
        _ = await Assert.That(first.Success).IsTrue();
        _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(0UL);
        hooks.StallNextFrameWrite();
        var pending = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(2, 1) with { EffectiveVoting = voting }, token);
        try
        {
            await hooks.Entered.WaitAsync(HangGuard, TimeProvider.System, token);
            clock.Advance(state.Options.ElectionTimeout / 2);
            _ = await Assert.That(follower.RenewContact(GroupId, "n2", 1, voting)).IsEqualTo(0UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, other)).IsEqualTo(0UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(1UL);
            clock.Advance(state.Options.ElectionTimeout / 2);
            _ = await Assert.That(state.HasRecentLeaderContact(state.Options.ElectionTimeout)).IsTrue();
            _ = await Assert.That(pending.IsCompleted).IsFalse();
            clock.Advance(state.Options.ElectionTimeout);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(0UL);
            _ = await Assert.That(state.HasRecentLeaderContact(state.Options.ElectionTimeout)).IsFalse();
        }
        finally
        {
            hooks.Release();
        }

        _ = await Assert.That((await pending).Success).IsTrue();
        _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(0UL);
    }

    /// <summary>Only the authenticated source of the exact pending commit can renew contact while its marker is stalled.</summary>
    /// <param name="announced">Whether the leader announced the commit on the wire.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CommitContactRequiresVerifiedHint(bool announced, CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-commit-contact");
        using var hooks = new StallableFollowerLogFaultHooks();
        var clock = new FakeTimeProvider();
        await using var registry = await OpenFollowerAsync(dir, hooks, clock, token);
        var state = registry.StateFor(GroupId);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());
        var voters = ReplicaVotingConfiguration.Stable(3);
        var voting = new ReplicaVotingRecord(1, 1, [GroupId, "n2", "n3"], in voters);
        var other = new ReplicaVotingRecord(1, 1, [GroupId, "n2", "n4"], in voters);
        _ = await Assert.That((await follower.AppendAsync(GroupId, Fingerprint, 1, VotingBatch(voting), token)).Success).IsTrue();
        _ = await Assert.That(registry.TryGetLog(GroupId, out var local)).IsTrue();
        var log = await Assert.That(local).IsNotNull();
        var hint = new FollowerBatch([], GroupId, 1, 1, 1, announced ? 1UL : 0UL) { EffectiveVoting = voting };
        _ = await Assert.That((await follower.AppendAsync(GroupId, Fingerprint, 1, hint, token)).Success).IsTrue();
        hooks.StallNextMetaWrite();
        var commit = log.AdvanceCommitAsync(1, token);
        try
        {
            await hooks.Entered.WaitAsync(HangGuard, TimeProvider.System, token);
            clock.Advance(state.Options.ElectionTimeout / 2);
            _ = await Assert.That(follower.RenewContact(GroupId, "n2", 1, voting)).IsEqualTo(0UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, other)).IsEqualTo(0UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(announced ? 1UL : 0UL);
            _ = await Assert.That(commit.IsCompleted).IsFalse();
            _ = await Assert.That(follower.RenewContact(GroupId, "n2", 2, voting)).IsEqualTo(0UL);
            _ = await Assert.That(state.HighestObservedTerm).IsEqualTo(2UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(2UL);
        }
        finally
        {
            hooks.Release();
        }

        _ = await Assert.That((await commit.WaitAsync(HangGuard, TimeProvider.System, token)).Success).IsTrue();
    }

    /// <summary>A newer probe fences the old leader even before its blocked append returns.</summary>
    /// <param name="sender">The voter sending the higher term.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(GroupId)]
    [Arguments("n2")]
    public async Task HigherProbeFencesBlockedAppend(string sender, CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-probe-term");
        using var hooks = new StallableFollowerLogFaultHooks();
        var clock = new FakeTimeProvider();
        await using var registry = await OpenFollowerAsync(dir, hooks, clock, token);
        var state = registry.StateFor(GroupId);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());
        var voters = ReplicaVotingConfiguration.Stable(3);
        var voting = new ReplicaVotingRecord(1, 1, [GroupId, "n2", "n3"], in voters);
        _ = await Assert.That((await follower.AppendAsync(GroupId, Fingerprint, 1, VotingBatch(voting), token)).Success).IsTrue();
        var reset = state.ElectionResetTimestamp();
        hooks.StallNextFrameWrite();
        var pending = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(2, 1) with { EffectiveVoting = voting }, token);
        try
        {
            await hooks.Entered.WaitAsync(HangGuard, TimeProvider.System, token);
            clock.Advance(state.Options.ElectionTimeout / 2);
            _ = await Assert.That(follower.RenewContact(GroupId, "non-voter", 3, voting)).IsEqualTo(0UL);
            _ = await Assert.That(state.HighestObservedTerm).IsEqualTo(1UL);
            _ = await Assert.That(follower.RenewContact(GroupId, sender, 2, voting)).IsEqualTo(0UL);
            _ = await Assert.That(state.HighestObservedTerm).IsEqualTo(2UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(2UL);
            _ = await Assert.That(state.ElectionResetTimestamp()).IsEqualTo(reset);
            _ = await Assert.That(pending.IsCompleted).IsFalse();
        }
        finally
        {
            hooks.Release();
        }

        _ = await Assert.That((await pending).Success).IsTrue();
        _ = await Assert.That(state.ElectionResetTimestamp()).IsEqualTo(reset);
        clock.Advance(state.Options.ElectionTimeout / 2);
        _ = await Assert.That(state.HasRecentLeaderContact(state.Options.ElectionTimeout)).IsFalse();
    }

    /// <summary>A probe paused at the election clock cannot renew a write that finishes before the timer update.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task CompletedAppendCannotRenewContact(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-probe-finish");
        using var hooks = new StallableFollowerLogFaultHooks();
        using var clock = new ProbeClock();
        await using var registry = await OpenFollowerAsync(dir, hooks, clock, token);
        var state = registry.StateFor(GroupId);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());
        var voters = ReplicaVotingConfiguration.Stable(3);
        var voting = new ReplicaVotingRecord(1, 1, [GroupId, "n2", "n3"], in voters);
        _ = await Assert.That((await follower.AppendAsync(GroupId, Fingerprint, 1, VotingBatch(voting), token)).Success).IsTrue();
        var reset = state.ElectionResetTimestamp();
        _ = await Assert.That(registry.TryGetLog(GroupId, out var local)).IsTrue();
        var log = await Assert.That(local).IsNotNull();

        // Drive the log directly so append completion cannot itself reset the election clock.
        var write = new FollowerLogAppendRequest(GroupId, 1, 1, 1, 0, Batch(2, 1).Entries) { EffectiveVoting = voting };
        hooks.StallNextFrameWrite();
        var pending = log.AppendAsync(write, Fingerprint, 1, token);
        Task<ulong> probe;
        try
        {
            await hooks.Entered.WaitAsync(HangGuard, TimeProvider.System, token);
            clock.Advance(state.Options.ElectionTimeout / 2);
            clock.PauseNextRead();
            probe = Task.Factory.StartNew(() => follower.RenewContact(GroupId, GroupId, 1, voting), token, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            await clock.Paused.WaitAsync(HangGuard, TimeProvider.System, token);
            hooks.Release();
            _ = await Assert.That((await pending.WaitAsync(HangGuard, TimeProvider.System, token)).Success).IsTrue();
        }
        finally
        {
            hooks.Release();
            clock.Resume();
        }

        _ = await Assert.That(await probe.WaitAsync(HangGuard, TimeProvider.System, token)).IsEqualTo(0UL);
        _ = await Assert.That(state.ElectionResetTimestamp()).IsEqualTo(reset);
    }

    /// <summary>A learner cannot depose a leader by listing itself as a voter in a heartbeat.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task HigherProbeRequiresLocalVote(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-probe-voters");
        using var hooks = new StallableFollowerLogFaultHooks();
        await using var registry = await OpenFollowerAsync(dir, hooks, new FakeTimeProvider(), token);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());
        var stable = ReplicaVotingConfiguration.Stable(3);
        var voters = new ReplicaVotingRecord(1, 1, [GroupId, "n2", "n3"], in stable);
        var claim = new ReplicaVotingRecord(2, 1, [GroupId, "n2", "n4"], in stable);
        _ = await Assert.That((await follower.AppendAsync(GroupId, Fingerprint, 1, VotingBatch(voters), token)).Success).IsTrue();
        _ = await Assert.That(registry.TryGetLog(GroupId, out var local)).IsTrue();
        var log = await Assert.That(local).IsNotNull();
        _ = await Assert.That((await log.AdvanceCommitAsync(1, token)).Success).IsTrue();
        var state = registry.StateFor(GroupId);
        _ = await Assert.That(state.BecomeLeader(1)).IsTrue();
        _ = await Assert.That(state.GrantAuthority(1)).IsTrue();

        _ = await Assert.That(follower.RenewContact(GroupId, "n4", 2, claim)).IsEqualTo(0UL);
        _ = await Assert.That(state.HighestObservedTerm).IsEqualTo(1UL);
        _ = await Assert.That(state.HasAuthority).IsTrue();

        // The new voter can fence this leader as soon as the joint record is in the local log.
        var transition = new ReplicaVotingConfiguration(4, 0b0111, 0b1011);
        var joint = new ReplicaVotingRecord(2, 1, [GroupId, "n2", "n3", "n4"], in transition);
        var append = new FollowerLogAppendRequest(GroupId, 1, 1, 1, 1, VotingBatch(joint).Entries);
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
        _ = await Assert.That(follower.RenewContact(GroupId, "n4", 2, joint)).IsEqualTo(0UL);
        _ = await Assert.That(state.HighestObservedTerm).IsEqualTo(2UL);
        _ = await Assert.That(state.HasAuthority).IsFalse();
    }

    /// <summary>A rejected configuration cannot renew contact while its payload is being validated.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RejectedBatchCannotRenewContact(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-probe-validation");
        using var hooks = new StallableFollowerLogFaultHooks();
        var clock = new FakeTimeProvider();
        await using var registry = await OpenFollowerAsync(dir, hooks, clock, token);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());
        var stable = ReplicaVotingConfiguration.Stable(3);
        var voting = new ReplicaVotingRecord(1, 1, [GroupId, "n2", "n3"], in stable);
        _ = await Assert.That((await follower.AppendAsync(GroupId, Fingerprint, 1, VotingBatch(voting), token)).Success).IsTrue();
        _ = await Assert.That(registry.TryGetLog(GroupId, out var local)).IsTrue();
        var log = await Assert.That(local).IsNotNull();
        var state = registry.StateFor(GroupId);
        var reset = state.ElectionResetTimestamp();
        clock.Advance(state.Options.ElectionTimeout / 2);

        // Read a record for index 1 at index 2. Probe synchronously inside the log's validation window.
        using var payload = new ProbedPayload(follower, voting);
        var entry = new FollowerLogEntry(2, 1, payload.Bytes);
        var request = new FollowerLogAppendRequest(GroupId, 1, 1, 1, 0, new[] { entry }) { EffectiveVoting = voting };
        var result = await log.AppendAsync(request, Fingerprint, 1, token);
        _ = await Assert.That(result.RefusalCode).IsEqualTo(FollowerLogRefusal.ChecksumMismatch);
        _ = await Assert.That(payload.ProbeResult).IsEqualTo(0UL);
        _ = await Assert.That(state.ElectionResetTimestamp()).IsEqualTo(reset);
    }

    private static FollowerBatch Batch(ulong logIndex, ulong prevIndex)
    {
        var record = new ReplicaLogRecord(
            logIndex,
            1,
            $"op-{logIndex}",
            "cache",
            new byte[] { 1 },
            "user-mutation",
            "cache",
            Encoding.UTF8.GetBytes("k"),
            "set",
            Encoding.UTF8.GetBytes("v"),
            ReadOnlyMemory<byte>.Empty,
            0,
            0,
            0);
        return new FollowerBatch([FollowerLogEntry.Of(in record)], "n1", 1, prevIndex, prevIndex == 0 ? 0UL : 1UL, 0);
    }

    private static async Task<ReplicaGroupRegistry> OpenFollowerAsync(string dir, StallableFollowerLogFaultHooks hooks, TimeProvider clock, CancellationToken token)
    {
        await SeededLogs.SeedGroupsAsync(dir, [GroupId], token);
        var options = new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, FaultHooks = hooks };
        var registry = new ReplicaGroupRegistry(dir, [GroupId], 3, Fingerprint, 1, NullLoggerFactory.Instance, options)
        {
            ElectionClock = clock,
            EntryPolicy = new ReplicaEntryPolicy(Guid.NewGuid()),
        };
        try
        {
            await registry.OpenAsync(token);
            registry.StateFor(GroupId).SetElectionDriven(true);
            return registry;
        }
        catch
        {
            await registry.DisposeAsync();
            throw;
        }
    }

    private static FollowerBatch VotingBatch(ReplicaVotingRecord voting)
    {
        var entry = new FollowerLogEntry(voting.Index, voting.Term, ReplicaVotingRecordCodec.Encode(voting));
        return new FollowerBatch([entry], GroupId, voting.Term, voting.Index - 1, voting.Index == 1 ? 0UL : 1UL, voting.Index - 1);
    }

    private sealed class ProbedPayload : MemoryManager<byte>
    {
        private readonly byte[] _bytes;
        private readonly ReplicaFollower _follower;
        private readonly ReplicaVotingRecord _voting;

        internal ProbedPayload(ReplicaFollower follower, ReplicaVotingRecord voting)
        {
            _follower = follower;
            _voting = voting;
            _bytes = ReplicaVotingRecordCodec.Encode(voting);
        }

        internal ReadOnlyMemory<byte> Bytes => CreateMemory(_bytes.Length);

        internal ulong? ProbeResult { get; private set; }

        public override Span<byte> GetSpan()
        {
            ProbeResult ??= _follower.RenewContact(GroupId, GroupId, 1, _voting);
            return _bytes;
        }

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }

    private sealed class ProbeClock : FakeTimeProvider, IDisposable
    {
        private readonly TaskCompletionSource _paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _resume = new();
        private int _armed;

        internal Task Paused => _paused.Task;

        public void Dispose() => _resume.Dispose();

        public override long GetTimestamp()
        {
            if (Interlocked.Exchange(ref _armed, 0) != 0)
            {
                _ = _paused.TrySetResult();
                if (!_resume.Wait(HangGuard, CancellationToken.None))
                    throw new TimeoutException("Heartbeat clock was not released.");
            }

            return base.GetTimestamp();
        }

        internal void PauseNextRead() => Volatile.Write(ref _armed, 1);

        internal void Resume() => _resume.Set();
    }
}
