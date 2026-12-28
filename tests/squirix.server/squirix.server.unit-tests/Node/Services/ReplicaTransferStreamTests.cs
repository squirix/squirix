using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>The stream of a state transfer: the messages it sends, how it batches the entries, how it ends on a refusal, a fault, a timeout and a cancellation.</summary>
[Immutable]
public sealed class ReplicaTransferStreamTests : ServerUnitTestBase
{
    private const string CacheName = "cache";
    private const string GroupId = TransferFixtures.GroupId;
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>The stall budget restarts with every accepted reply, so two pauses that each stay under it end nothing although together they pass it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AcceptedReplyRestartsStallBudget(CancellationToken cancellationToken)
    {
        var (_, walk, _) = Leader(3, cancellationToken);
        var clock = new TimerSpyClock();
        var chunks = new List<byte[]>();
        var gateway = new ScriptedTransferGateway { OnSnapshot = chunk => chunks.Add(chunk.ToArray()) };
        gateway.BusyFor("begin", 4);
        gateway.BusyFor("snapshot", 1);
        gateway.BusyFor("entries", 4);
        var options = new ReplicaTransferOptions { JournalStallBudget = TimeSpan.FromSeconds(3) };
        var run = new ReplicaTransferStream(gateway, options, Header(), "n1", clock).RunAsync(Snapshot(), walk, cancellationToken);

        var delays = await DriveBackoffsAsync(clock, run, cancellationToken);
        var result = await run;

        _ = await Assert.That(result.Outcome).IsEqualTo(ReplicaTransferOutcome.Transferred);
        var expected = TransferFixtures.Image();
        _ = await Assert.That(gateway.Baseline?.SnapshotChecksum).IsEqualTo(TransferFixtures.ChecksumOf(expected));
        _ = await Assert.That(chunks.Count).IsEqualTo(2);
        _ = await Assert.That(chunks[0].AsSpan().SequenceEqual(expected)).IsTrue();
        _ = await Assert.That(chunks[1].AsSpan().SequenceEqual(expected)).IsTrue();
        var total = TimeSpan.Zero;
        foreach (var delay in CollectionsMarshal.AsSpan(delays))
            total += delay;

        _ = await Assert.That(total).IsGreaterThan(options.JournalStallBudget);
    }

    /// <summary>A batch carries at most 512 entries however small they are.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BatchesStopAtTheEntryCap(CancellationToken cancellationToken)
    {
        var (_, walk, clock) = Leader(513, cancellationToken);
        var gateway = new ScriptedTransferGateway();

        _ = await StreamTo(gateway, clock).RunAsync(Snapshot(), walk, cancellationToken);

        _ = await Assert.That(string.Join(',', gateway.Batches)).IsEqualTo("512,1");
    }

    /// <summary>The buffers of a message stay unchanged until the call returns, and a deadline travels as absolute ticks.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BuffersStayUnchangedUntilTheCallReturns(CancellationToken cancellationToken)
    {
        var (cache, walk, clock) = Leader(0, cancellationToken);
        var deadline = clock.GetUtcNow().UtcDateTime.AddHours(1);
        cache.Set(new CacheKey(CacheName, "key-1"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v1"), 1, deadline), cancellationToken);
        var gateway = new ScriptedTransferGateway { HoldAt = "entries" };
        byte[]? before = null;
        gateway.OnEntries = entries => before = [.. entries.Span[0].Key.Span, .. entries.Span[0].Payload.Span];
        var run = StreamTo(gateway, clock).RunAsync(Snapshot(), walk, cancellationToken);
        await gateway.Held.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        var held = gateway.Sent[0];
        byte[] during = [.. held[0].Key.Span, .. held[0].Payload.Span];
        gateway.Release();
        _ = await run;

        var originalBytes = await Assert.That<byte[]>(before).IsNotNull();
        _ = await Assert.That(Convert.ToHexString(during)).IsEqualTo(Convert.ToHexString(originalBytes));
        _ = await Assert.That(held[0].ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
    }

    /// <summary>A busy answer of a higher term ends the stream as superseded, and a stall while other followers wait ends it as yielded with an abort, both without a wait.</summary>
    /// <param name="higherTerm">Whether the busy answer carries a higher term; otherwise the stream is told that other followers wait.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task BusyAnswerEndsStreamEarly(bool higherTerm, CancellationToken cancellationToken)
    {
        var (_, walk, clock) = Leader(1, cancellationToken);
        var gateway = new ScriptedTransferGateway { ReplyTerm = higherTerm ? 5UL : 1UL };
        gateway.BusyFor("wipe", int.MaxValue);
        var paused = 0;
        var stream = new ReplicaTransferStream(gateway, new ReplicaTransferOptions(), Header(), "n1", clock) { Paused = () => Interlocked.Increment(ref paused), OthersWait = static () => true };

        var result = await stream.RunAsync(Snapshot(), walk, cancellationToken);

        var expected = higherTerm ? ReplicaTransferOutcome.Superseded : ReplicaTransferOutcome.Yielded;
        _ = await Assert.That(result.Outcome).IsEqualTo(expected);
        _ = await Assert.That(string.Join(',', gateway.Calls)).IsEqualTo(higherTerm ? "begin,snapshot,wipe" : "begin,snapshot,wipe,abort");
        _ = await Assert.That(paused).IsEqualTo(higherTerm ? 0 : 1);
    }

    /// <summary>A step the follower answers as busy is sent again unchanged after a delay that doubles to two seconds; the pause is announced once per stall.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BusyStepIsResentAfterGrowingDelays(CancellationToken cancellationToken)
    {
        var (_, walk, _) = Leader(3, cancellationToken);
        var clock = new TimerSpyClock();
        var gateway = new ScriptedTransferGateway();
        gateway.BusyFor("entries", 5);
        var paused = 0;
        var run = new ReplicaTransferStream(gateway, new ReplicaTransferOptions(), Header(), "n1", clock) { Paused = () => Interlocked.Increment(ref paused) }.RunAsync(
            Snapshot(),
            walk,
            cancellationToken);

        var delays = await DriveBackoffsAsync(clock, run, cancellationToken);
        var result = await run;

        _ = await Assert.That(result.Outcome).IsEqualTo(ReplicaTransferOutcome.Transferred);
        _ = await Assert.That(string.Join(',', delays.ConvertAll(static delay => delay.TotalMilliseconds.ToString(CultureInfo.InvariantCulture))))
                        .IsEqualTo("250,500,1000,2000,2000");
        _ = await Assert.That(string.Join(',', gateway.Calls)).IsEqualTo("begin,snapshot,wipe,entries,entries,entries,entries,entries,entries,end");
        _ = await Assert.That(string.Join(',', gateway.Sequences)).IsEqualTo("1,2,3,3,3,3,3,3,4");
        _ = await Assert.That(string.Join(',', gateway.Batches)).IsEqualTo("3,3,3,3,3,3");
        _ = await Assert.That(paused).IsEqualTo(1);
        var totals = ReplicaStateHarness.TotalsOf(gateway.Sent[0]);
        _ = await Assert.That(gateway.End).IsEqualTo((totals.EntryCount, totals.Crc));
    }

    /// <summary>A sender that starts draining ends the stream as aborted, and a canceled pass ends it by throwing, without an abort.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DrainAbortsAndCancellationThrows(CancellationToken cancellationToken)
    {
        var (_, walk, clock) = Leader(1, cancellationToken);
        using var draining = new CancellationTokenSource();
        var drained = new ScriptedTransferGateway { HoldAt = "wipe" };
        var drain = new ReplicaTransferStream(drained, new ReplicaTransferOptions(), Header(), "n1", clock) { Draining = draining.Token }.RunAsync(
            Snapshot(),
            walk,
            cancellationToken);
        await drained.Held.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
        await draining.CancelAsync();
        var aborted = await drain;

        using var pass = new CancellationTokenSource();
        var canceled = new ScriptedTransferGateway { HoldAt = "wipe" };
        var cancel = new ReplicaTransferStream(canceled, new ReplicaTransferOptions(), Header(), "n1", clock).RunAsync(Snapshot(), walk, pass.Token);
        await canceled.Held.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
        await pass.CancelAsync();
        var thrown = false;
        try
        {
            _ = await cancel;
        }
        catch (OperationCanceledException) when (pass.IsCancellationRequested)
        {
            thrown = true;
        }

        _ = await Assert.That(aborted.Outcome).IsEqualTo(ReplicaTransferOutcome.Aborted);
        _ = await Assert.That(string.Join(',', drained.Calls)).EndsWith(",abort");
        _ = await Assert.That(thrown).IsTrue();
        _ = await Assert.That(canceled.Aborts).IsEqualTo(0);
    }

    /// <summary>A sender that starts draining while the stream waits to resend a busy step ends it as aborted.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DrainDuringBusyWaitAborts(CancellationToken cancellationToken)
    {
        var (_, walk, _) = Leader(3, cancellationToken);
        var clock = new TimerSpyClock();
        var gateway = new ScriptedTransferGateway();
        gateway.BusyFor("wipe", int.MaxValue);
        using var draining = new CancellationTokenSource();
        var run = new ReplicaTransferStream(gateway, new ReplicaTransferOptions(), Header(), "n1", clock) { Draining = draining.Token }.RunAsync(
            Snapshot(),
            walk,
            cancellationToken);
        while (clock.BackoffCount == 0 && !run.IsCompleted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Yield();
        }

        await draining.CancelAsync();
        var result = await run;

        _ = await Assert.That(result.Outcome).IsEqualTo(ReplicaTransferOutcome.Aborted);
        _ = await Assert.That(gateway.Aborts).IsEqualTo(1);
    }

    /// <summary>A call canceled by the drain of the sender surfaces as a transport fault, and the stream still ends as aborted, not as unreachable.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DrainFaultInCallIsAborted(CancellationToken cancellationToken)
    {
        var (_, walk, clock) = Leader(1, cancellationToken);
        using var draining = new CancellationTokenSource();
        var gateway = new ScriptedTransferGateway { HoldAt = "wipe", CancelFailsInTransport = true };
        var run = new ReplicaTransferStream(gateway, new ReplicaTransferOptions(), Header(), "n1", clock) { Draining = draining.Token }.RunAsync(
            Snapshot(),
            walk,
            cancellationToken);
        await gateway.Held.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        await draining.CancelAsync();
        var result = await run;

        _ = await Assert.That(result.Outcome).IsEqualTo(ReplicaTransferOutcome.Aborted);
        _ = await Assert.That(gateway.Aborts).IsEqualTo(1);
    }

    /// <summary>A transport fault or a step that outlives its timeout ends the stream as unreachable and sends exactly one abort.</summary>
    /// <param name="fault">Whether the step fails in transport; otherwise it is held until the step timeout.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task FaultOrTimeoutSendsOneAbort(bool fault, CancellationToken cancellationToken)
    {
        var (_, walk, clock) = Leader(1, cancellationToken);
        var gateway = fault ? new ScriptedTransferGateway { FailAt = "entries" } : new ScriptedTransferGateway { HoldAt = "entries" };
        var options = new ReplicaTransferOptions { StepTimeout = TimeSpan.FromSeconds(5) };
        var run = new ReplicaTransferStream(gateway, options, Header(), "n1", clock).RunAsync(Snapshot(), walk, cancellationToken);
        if (!fault)
        {
            await gateway.Held.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            clock.Advance(options.StepTimeout);
        }

        var result = await run;

        _ = await Assert.That(result.Outcome).IsEqualTo(ReplicaTransferOutcome.Unreachable);
        _ = await Assert.That(gateway.Aborts).IsEqualTo(1);
        _ = await Assert.That(string.Join(',', gateway.Calls)).EndsWith(",abort");
    }

    /// <summary>A transfer is a begin, the snapshot, wipe steps while the receiver asks for more, the entries, and an end with the count and the checksum of what was sent.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task MessagesFollowTheProtocol(CancellationToken cancellationToken)
    {
        var (_, walk, clock) = Leader(3, cancellationToken);
        var gateway = new ScriptedTransferGateway();
        gateway.SetWipeSteps(2);
        var stream = StreamTo(gateway, clock);

        var result = await stream.RunAsync(Snapshot(), walk, cancellationToken);

        _ = await Assert.That(result).IsEqualTo(new ReplicaTransferStream.Result(ReplicaTransferOutcome.Transferred, string.Empty));
        _ = await Assert.That(string.Join(',', gateway.Calls)).IsEqualTo("begin,snapshot,wipe,wipe,wipe,entries,end");
        _ = await Assert.That(string.Join(',', gateway.Sequences)).IsEqualTo("1,2,3,4,5,6");
        _ = await Assert.That(gateway.TransferIdCount).IsEqualTo(1);
        var totals = ReplicaStateHarness.TotalsOf([.. AllEntries(gateway)]);
        _ = await Assert.That(gateway.End).IsEqualTo((totals.EntryCount, totals.Crc));
        _ = await Assert.That((stream.Entries, totals.EntryCount)).IsEqualTo((3UL, 3UL));
    }

    /// <summary>An entry larger than the message budget travels alone, and no other batch passes the budget.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OversizedEntryTravelsAlone(CancellationToken cancellationToken)
    {
        var (cache, walk, clock) = Leader(2, cancellationToken);
        cache.Set(
            new CacheKey(CacheName, "big"),
            new NodeCacheEntry<StoredValue>(StoredValue.FromText(new string('x', ReplicaTransferOptions.MessageBudgetBytes + 1024))),
            cancellationToken);
        var gateway = new ScriptedTransferGateway();

        var result = await StreamTo(gateway, clock).RunAsync(Snapshot(), walk, cancellationToken);

        _ = await Assert.That(result.Outcome).IsEqualTo(ReplicaTransferOutcome.Transferred);
        var entries = 0;
        var alone = 0;
        var othersWithinBudget = true;
        foreach (var batch in CollectionsMarshal.AsSpan(gateway.Sent))
        {
            long bytes = 0;
            foreach (var entry in batch)
                bytes += ReplicaTransferBatch.SizeOf(entry.CacheName, entry.Key.Length, entry.Payload.Length);

            entries += batch.Length;
            if (batch.Length == 1 && bytes > ReplicaTransferOptions.MessageBudgetBytes)
                alone++;
            else
                othersWithinBudget &= bytes <= ReplicaTransferOptions.MessageBudgetBytes;
        }

        _ = await Assert.That((entries, alone, othersWithinBudget)).IsEqualTo((3, 1, true));
    }

    /// <summary>Both ends real: the stream feeds the receiver, which counts and checksums the same entries, wipes the old keys and completes the copy at the snapshot index.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RealReceiverCompletesTheCopy(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-stream-receiver");
        await using var harness = await ReplicaStateHarness.OpenAsync(dir, cancellationToken, new ReplicaTransferOptions { WipeStepKeys = 1 });
        harness.Seed(cancellationToken, "stale-1", "stale-2", "other-1");
        var (cache, walk, _) = Leader(3, cancellationToken);
        var unicodeKey = new CacheKey(CacheName, "ключ-🌍");
        cache.Set(unicodeKey, new NodeCacheEntry<StoredValue>(StoredValue.FromText("unicode")), cancellationToken);
        var gateway = new ReceiverGateway(harness.Receiver);
        var stream = new ReplicaTransferStream(gateway, new ReplicaTransferOptions(), Header(), "n1", harness.Clock);

        var result = await stream.RunAsync(Snapshot(), walk, cancellationToken);

        _ = await Assert.That(result).IsEqualTo(new ReplicaTransferStream.Result(ReplicaTransferOutcome.Transferred, string.Empty));
        _ = harness.Registry.TryGetLog(GroupId, out var log);
        var status = await log!.GetStatusAsync(cancellationToken);
        _ = await Assert.That((log.IsComplete, status.LastAppliedIndex)).IsEqualTo((true, TransferFixtures.SnapshotIndex));
        _ = await Assert.That(harness.Cache.GetEntry(new CacheKey(CacheName, "stale-1"), cancellationToken)).IsNull();
        _ = await Assert.That(harness.Cache.GetEntry(new CacheKey(CacheName, "other-1"), cancellationToken)).IsNotNull();
        var unicodeEntry = harness.Cache.GetEntry(unicodeKey, cancellationToken);
        _ = await Assert.That(StoredValueProbe.Text(unicodeEntry?.Value)).IsEqualTo("unicode");
        for (var i = 0; i < 3; i++)
            _ = await Assert.That(harness.Cache.GetEntry(new CacheKey(CacheName, $"key-{i}"), cancellationToken)).IsNotNull();
    }

    /// <summary>Any refusal ends the stream with its code and sends no abort; a reply of a higher term ends it as superseded.</summary>
    /// <param name="code">The refusal code.</param>
    /// <param name="term">The term of the reply.</param>
    /// <param name="expected">The name of the outcome.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments("transfer-busy", 1UL, "follower_refused")]
    [Arguments("journal-full", 1UL, "follower_refused")]
    [Arguments("stale-term", 5UL, "superseded")]
    public async Task RefusalEndsWithoutAbort(string code, ulong term, string expected, CancellationToken cancellationToken)
    {
        var (_, walk, clock) = Leader(1, cancellationToken);
        var gateway = new ScriptedTransferGateway { RefuseAt = "begin", RefusalCode = code, ReplyTerm = term };
        List<ReplicaTransferReply> seen = [];
        var stream = new ReplicaTransferStream(gateway, new ReplicaTransferOptions(), Header(), "n1", clock) { Replies = seen.Add };

        var result = await stream.RunAsync(Snapshot(), walk, cancellationToken);

        var reason = string.Equals(expected, "follower_refused", StringComparison.Ordinal) ? code : string.Empty;
        _ = await Assert.That((ReplicaTransferOutcomeNames.Of(result.Outcome), result.Reason)).IsEqualTo((expected, reason));
        _ = await Assert.That(string.Join(',', gateway.Calls)).IsEqualTo("begin");
        _ = await Assert.That((seen.Count, seen[0].Term)).IsEqualTo((1, term));
    }

    /// <summary>A busy follower maintains election contact until the stall budget ends in journal-full.</summary>
    /// <param name="milliseconds">Election interval, or zero for a stream without elections.</param>
    /// <param name="seconds">Journal stall budget.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(0, 30)]
    [Arguments(400, 3)]
    [Arguments(2000, 3)]
    public async Task StallBudgetEndsAsJournalFull(int milliseconds, int seconds, CancellationToken cancellationToken)
    {
        var (_, walk, _) = Leader(3, cancellationToken);
        var clock = new TimerSpyClock();
        var gateway = new ScriptedTransferGateway();
        gateway.BusyFor("wipe", int.MaxValue);
        var options = new ReplicaTransferOptions { JournalStallBudget = TimeSpan.FromSeconds(seconds) };
        var stream = new ReplicaTransferStream(gateway, options, Header(), "n1", clock)
        {
            ContactTimeout = milliseconds == 0 ? null : TimeSpan.FromMilliseconds(milliseconds),
        };
        var run = stream.RunAsync(Snapshot(), walk, cancellationToken);
        var delays = await DriveBackoffsAsync(clock, run, cancellationToken);
        var elapsed = TimeSpan.Zero;
        foreach (var delay in delays)
        {
            if (milliseconds > 0)
                _ = await Assert.That(delay).IsLessThanOrEqualTo(TimeSpan.FromMilliseconds(milliseconds) / 2);
            elapsed += delay;
        }

        _ = await Assert.That(elapsed).IsGreaterThanOrEqualTo(options.JournalStallBudget);
        var result = await run;

        _ = await Assert.That(result).IsEqualTo(new ReplicaTransferStream.Result(ReplicaTransferOutcome.FollowerRefused, RefusalCodes.JournalFull));
        _ = await Assert.That(gateway.Aborts).IsEqualTo(1);
        _ = await Assert.That(string.Join(',', gateway.Calls)).EndsWith(",abort");
    }

    private static List<ReplicaStateEntry> AllEntries(ScriptedTransferGateway gateway)
    {
        List<ReplicaStateEntry> all = [];
        foreach (var batch in CollectionsMarshal.AsSpan(gateway.Sent))
            all.AddRange(batch);

        return all;
    }

    /// <summary>Fires each backoff timer of the stream once it exists, until the run ends.</summary>
    /// <param name="clock">The clock of the stream.</param>
    /// <param name="run">The running stream.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The delays the stream waited, in order.</returns>
    private static async Task<List<TimeSpan>> DriveBackoffsAsync(TimerSpyClock clock, Task run, CancellationToken cancellationToken)
    {
        List<TimeSpan> waited = [];
        while (!run.IsCompleted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (waited.Count < clock.BackoffCount)
            {
                var delay = clock.BackoffAt(waited.Count);
                waited.Add(delay);
                clock.Advance(delay);
            }
            else
            {
                await Task.Yield();
            }
        }

        return waited;
    }

    private static ReplicaRpcHeader Header() => new(GroupId, TransferFixtures.Fingerprint, 1UL, 1UL, "n2", "n2");

    private static (ICacheOwner<StoredValue> Cache, ReplicaGroupEntries Walk, FakeTimeProvider Clock) Leader(int keys, CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var cache = TestCache.CreateStoredValue(clock, committedRecords: true);
        for (var i = 0; i < keys; i++)
            cache.Set(new CacheKey(CacheName, $"key-{i}"), new NodeCacheEntry<StoredValue>(StoredValue.FromText($"v{i}")), cancellationToken);

        var locator = INodeLocator.Mock(MockBehavior.Strict);
        _ = locator.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns(GroupId);
        return (cache, new ReplicaGroupEntries(cache, locator.Object), clock);
    }

    private static GroupSnapshot Snapshot() => new(
        GroupId,
        TransferFixtures.Fingerprint,
        1UL,
        TransferFixtures.SnapshotTerm,
        TransferFixtures.SnapshotIndex,
        TransferFixtures.SnapshotIndex,
        [],
        new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc));

    private static ReplicaTransferStream StreamTo(ScriptedTransferGateway gateway, FakeTimeProvider clock) => new(gateway, new ReplicaTransferOptions(), Header(), "n1", clock);

    /// <summary>Routes the messages of a stream to a receiver, as the replication service does.</summary>
    private sealed class ReceiverGateway : IReplicaTransferGateway
    {
        private readonly ReplicaTransferReceiver _receiver;

        internal ReceiverGateway(ReplicaTransferReceiver receiver)
        {
            _receiver = receiver;
        }

        public Task<ReplicaTransferReply> AbortAsync(string nodeId, ReplicaRpcHeader header, string transferId, CancellationToken cancellationToken) =>
            _receiver.AbortAsync(SenderOf(in header, transferId), cancellationToken);

        public Task<ReplicaTransferReply> BeginAsync(
            string nodeId,
            ReplicaRpcHeader header,
            string transferId,
            ReplicaTransferBaseline baseline,
            CancellationToken cancellationToken) => _receiver.BeginAsync(SenderOf(in header, transferId), baseline, cancellationToken);

        public Task<ReplicaTransferReply> SendAsync(string nodeId, ReplicaRpcHeader header, ReplicaTransferMessage message, CancellationToken cancellationToken) =>
            message.Step switch
            {
                ReplicaTransferStep.Snapshot => _receiver.SnapshotAsync(
                    SenderOf(in header, message.TransferId),
                    message.Sequence,
                    message.Offset,
                    message.Chunk,
                    cancellationToken),
                ReplicaTransferStep.Wipe => _receiver.WipeAsync(SenderOf(in header, message.TransferId), message.Sequence, cancellationToken),
                ReplicaTransferStep.Entries => _receiver.EntriesAsync(SenderOf(in header, message.TransferId), message.Sequence, message.Entries, cancellationToken),
                ReplicaTransferStep.End => _receiver.EndAsync(SenderOf(in header, message.TransferId), message.Sequence, message.EntryCount, message.EntriesCrc, cancellationToken),
                _ => throw new ArgumentOutOfRangeException(nameof(message), message.Step, "Unsupported transfer step."),
            };

        private static ReplicaTransferHeader SenderOf(in ReplicaRpcHeader header, string transferId) => new(header.GroupId, transferId, header.LeaderNodeId, header.Term);
    }

    /// <summary>A fake clock that records the timers made for the short waits of the stream, so a test fires each one once it exists.</summary>
    [ThreadSafe]
    private sealed class TimerSpyClock : FakeTimeProvider
    {
        private static readonly TimeSpan LongestBackoff = TimeSpan.FromSeconds(2);
        private readonly List<TimeSpan> _backoffs = [];
        private readonly Lock _sync = new();

        internal TimerSpyClock()
            : base(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero))
        {
        }

        /// <summary>Gets the number of backoff timers made so far; the longer step timeouts are not counted.</summary>
        internal int BackoffCount
        {
            get
            {
                lock (_sync)
                    return _backoffs.Count;
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            // The timer exists before a test can see it, so an advance that follows always fires it.
            var timer = base.CreateTimer(callback, state, dueTime, period);
            if (dueTime > LongestBackoff)
                return timer;
            lock (_sync)
                _backoffs.Add(dueTime);

            return timer;
        }

        /// <summary>Reads the delay of a backoff timer.</summary>
        /// <param name="index">The position of the timer, in the order they were made.</param>
        /// <returns>The delay.</returns>
        internal TimeSpan BackoffAt(int index)
        {
            lock (_sync)
                return _backoffs[index];
        }
    }
}
