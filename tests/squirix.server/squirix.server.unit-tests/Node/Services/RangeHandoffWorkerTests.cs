using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Only applied reservations can be resumed by the metadata worker.</summary>
public sealed class RangeHandoffWorkerTests
{
    private static readonly TimeSpan ActiveRetry = TimeSpan.FromMilliseconds(25);
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(5);
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly RangeRoute Successor = Parent with { Id = Id(5), Owner = Target, Epoch = 2 };
    private static readonly RangeChange Change = new(Id(6), Id(7), 1, 1, [Parent], [Successor]);

    private static readonly RangeTransferIdentity Identity = RangeHandoffProof.Identity(Cluster, Change);

    /// <summary>Age since the slow append and its actual duration are distinct in both scheduler diagnostics.</summary>
    [Test]
    public async Task AppendDurationIsSeparateFromSampleAge()
    {
        var logger = new EventRecordingLogger();
        var events = new RangeHandoffEvents(logger);
        var sample = new CatalogHandoffLoad.Sample(HandoffPressure.Storage, new CatalogHandoffLoad.StorageSignal("source", "recent-slow-append", 780, 12.5));
        events.Report(Reserve(), (1, 0, true), in sample, false, null);
        events.Deferred(Identity, "admission", in sample);
        const string expected = "group=source ageMs=780.00 appendLatencyMs=12.50";
        _ = await Assert.That(logger.Count(4103, expected)).IsEqualTo(1);
        _ = await Assert.That(logger.Count(4103, "timestamp=")).IsEqualTo(1);
        _ = await Assert.That(logger.Count(4105, expected + " timestamp=")).IsEqualTo(1);
    }

    /// <summary>Every observation is a new slow append. The host must still admit a plan and veto a late refusal.</summary>
    [Test]
    public async Task ContinuousJournalLatencyAllowsPlanning()
    {
        var clock = new FakeTimeProvider();
        var load = new CatalogHandoffLoad(clock);
        await using var journal = new SnapshotCutJournal(1, 1) { RecentAppendLatencyMs = 12 };
        var host = new RangeHostWork(
            _ =>
            {
                journal.AppendedOps++;
                var signal = load.ObserveJournal(journal, "source");
                return new CatalogHandoffLoad.Sample(signal.Pressure, signal);
            },
            clock);
        using var initial = host.AcquirePlan();
        _ = await Assert.That(initial).IsNull();
        for (var i = 0; i < 5; i++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(200));
            using var plan = host.AcquirePlan();
            _ = await Assert.That(plan).IsNotNull();
            _ = await Assert.That(host.PlanningBlocked(out _)).IsFalse();
        }

        journal.AtHighWater = true;
        _ = await Assert.That(host.PlanningBlocked(out var veto)).IsTrue();
        _ = await Assert.That(veto.Pressure).IsEqualTo(HandoffPressure.StorageBlocked);
    }

    /// <summary>Planning reports the original journal sample even if pressure changes before logging.</summary>
    [Test]
    public async Task DeferredPlanKeepsAdmissionSample()
    {
        var clock = new FakeTimeProvider();
        var load = new CatalogHandoffLoad(clock);
        await using var journal = new SnapshotCutJournal(1, 1) { RecentAppendLatencyMs = 12.5, AppendedOps = 42 };
        var host = new RangeHostWork(
            _ =>
            {
                var signal = load.ObserveJournal(journal, "other-group");
                return new CatalogHandoffLoad.Sample(signal.Pressure, signal);
            },
            clock);
        var logger = new EventRecordingLogger();
        var events = new RangeHandoffEvents(logger);
        using var permit = host.AcquirePlan(out var sample);
        _ = await Assert.That(permit).IsNull();
        clock.Advance(TimeSpan.FromSeconds(2));
        journal.AtHighWater = true;
        events.Deferred(Identity, "admission", in sample);
        _ = await Assert.That(logger.Count(4105, "storage=journal-latency group=other-group ageMs=0.00 journalLatencyMs=12.50 journalAppends=42")).IsEqualTo(1);
        using var next = host.AcquirePlan(out var fresh);
        _ = await Assert.That(next).IsNull();
        events.Deferred(Identity, "admission", in fresh);
        _ = await Assert.That(logger.Count(4105, "storage=journal-high-water group=other-group journalAppends=42")).IsEqualTo(1);
        _ = await Assert.That(fresh.Pressure).IsEqualTo(HandoffPressure.StorageBlocked);
    }

    /// <summary>Only new journal samples renew a latency pause. High water remains blocking until cleared.</summary>
    [Test]
    public async Task IdleJournalDoesNotBlockExpansion()
    {
        var clock = new FakeTimeProvider();
        var load = new CatalogHandoffLoad(clock);
        await using var journal = new SnapshotCutJournal(1, 1) { RecentAppendLatencyMs = 10 };
        _ = await Assert.That(load.JournalBusy(journal)).IsTrue();
        clock.Advance(TimeSpan.FromMilliseconds(999));
        _ = await Assert.That(load.JournalBusy(journal)).IsTrue();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        _ = await Assert.That(load.JournalBusy(journal)).IsFalse();
        journal.AppendedOps++;
        _ = await Assert.That(load.JournalBusy(journal)).IsTrue();
        journal.AtHighWater = true;
        clock.Advance(TimeSpan.FromMinutes(1));
        _ = await Assert.That(load.JournalBusy(journal)).IsTrue();
        journal.AtHighWater = false;
        _ = await Assert.That(load.JournalBusy(journal)).IsFalse();
        journal.AppendedOps++;
        journal.RecentAppendLatencyMs = 9;
        _ = await Assert.That(load.JournalBusy(journal)).IsFalse();
    }

    /// <summary>A retry reports the actual resource signal and the last durable transition separately.</summary>
    [Test]
    public async Task ReportSeparatesPressureFromRetry()
    {
        var logger = new EventRecordingLogger();
        var events = new RangeHandoffEvents(logger);
        events.Report(
            Reserve(),
            (0, 1, false),
            new CatalogHandoffLoad.Sample(HandoffPressure.Storage, new CatalogHandoffLoad.StorageSignal("metadata", "append-refused")),
            true,
            nameof(TimeoutException));
        _ = await Assert.That(logger.Count(4103, "storage=append-refused group=metadata")).IsEqualTo(1);
        _ = await Assert.That(logger.Count(4103, "pressure=Storage retry=True lastError=TimeoutException")).IsEqualTo(1);
        _ = await Assert.That(logger.Count(4103, $"[{Change.Attempt:N} transfer=True reserved=9")).IsEqualTo(1);
    }

    /// <summary>A refused split has no transfer entry, but must use the active retry schedule.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RefusedSplitRemainsPending(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var catalog = Reserve(Split());
        var calls = 0;
        var retried = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var peers = new RangeHandoffDriver.Peers(
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _) => throw new InvalidOperationException(),
            static (_, _) => throw new InvalidOperationException())
        {
            GeometryAsync = (_, _) =>
            {
                if (Interlocked.Increment(ref calls) == 2)
                    retried.SetResult();
                return Task.FromException<RangeGeometryRecord>(new IOException("Owner is applying the catalog."));
            },
        };
        using var term = CancellationTokenSource.CreateLinkedTokenSource(token);
        var worker = new RangeHandoffWorker(clock, "a", 1, peers);
        var running = worker.RunAsync(() => catalog, static () => default, term.Token);
        try
        {
            _ = await Assert.That(calls).IsEqualTo(1);
            clock.Advance(ActiveRetry);
            await retried.Task.WaitAsync(HangGuard, TimeProvider.System, token);
            _ = await Assert.That(calls).IsEqualTo(2);
        }
        finally
        {
            await term.CancelAsync();
            await running;
        }
    }

    /// <summary>A replacement metadata leader resumes from the applied owner record at every lost reply.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">A split decision leaves the revision unchanged.</exception>
    /// <exception cref="TimeoutException">The simulated catalog loses its reply after committing the decision.</exception>
    [Test]
    public async Task ResumeDoesNotRepeatGeometryEffect(CancellationToken token)
    {
        var split = Split();
        var calls = 0;
        var catalog = Reserve(split);
        var peers = new RangeHandoffDriver.Peers(
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _, _) => throw new InvalidOperationException(),
            DecideAsync,
            static (_, _) => throw new InvalidOperationException())
        {
            GeometryAsync = AdvanceAsync,
        };

        for (var i = 0; i < 3; i++)
        {
            var clock = new FakeTimeProvider();
            var worker = new RangeHandoffWorker(clock, "a", 1, peers);
            var expected = catalog.Revision + 1;
            await RunToAsync(worker, expected);
            _ = await Assert.That(catalog.Revision).IsEqualTo(expected);
            catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(catalog));
        }

        _ = await Assert.That(calls).IsEqualTo(3);
        _ = await Assert.That(catalog.Ranges!.Routes.AsSpan().SequenceEqual(split.Successors.AsSpan())).IsTrue();
        _ = await Assert.That(catalog.Ranges.Metadata.Decisions[0].Released).IsEqualTo(catalog.Revision);
        return;

        Task RunToAsync(RangeHandoffWorker worker, ulong expected)
        {
            return worker.RunAsync(() => catalog.Revision < expected ? catalog : null, static () => default, token);
        }

        Task<RangeGeometryRecord> AdvanceAsync(RangeDecision proof, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var step = RangeGeometryDriver.Expected(proof);
            var item = new RangeGeometryRecord(
                Cluster,
                split,
                9,
                step,
                new HandoffLogPosition(ulong.CreateChecked(10 + calls++), 3),
                new HandoffLogPosition(10, 3),
                new HandoffLogPosition(proof.Decision, proof.DecisionTerm),
                new HandoffLogPosition(proof.Published, proof.PublicationTerm));
            return Task.FromResult(RangeGeometryRecord.Decode(item.Encode()));
        }

        Task<CatalogCheckpoint> DecideAsync(CatalogLogCommand command, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var updated = RangeDecisionLedger.Apply(catalog, command.Range!, catalog.Revision + 1, ulong.CreateChecked(calls + 1));
            if (updated.Revision == catalog.Revision)
                throw new InvalidOperationException("Split failed to advance.");

            catalog = updated;
            throw new TimeoutException("Lost the catalog reply after commit.");
        }
    }

    /// <summary>Committed aborts still need cleanup, while a released reservation is terminal.</summary>
    [Test]
    public async Task ResumesOnlyOutstandingCatalogWork()
    {
        var reserved = Reserve();
        var pending = RangeHandoffWorker.Pending(reserved);
        _ = await Assert.That(pending.Count).IsEqualTo(1);
        _ = await Assert.That(pending[0]).IsEqualTo(new RangeBatchScheduler.Work(Identity, RangeBatchScheduler.Phase.Frozen));
        var aborted = RangeDecisionLedger.Apply(reserved, new RangeCatalogCommand(RangeCatalogAction.Abort, 9, Change), 10, 3);
        _ = await Assert.That(RangeHandoffWorker.Pending(aborted)[0].Phase).IsEqualTo(RangeBatchScheduler.Phase.Decided);
        var ranges = aborted.Ranges!;
        var metadata = ranges.Metadata with { Decisions = [ranges.Metadata.Decisions[0] with { Released = 11 }] };
        var released = aborted with { Ranges = ranges with { Metadata = metadata } };
        _ = await Assert.That(RangeHandoffWorker.Pending(released).Count).IsEqualTo(0);
        _ = await Assert.That(RangeHandoffWorker.Pending(reserved with { Ranges = null }).Count).IsEqualTo(0);
    }

    /// <summary>Retry diagnostics distinguish the failing phase and status without copying request details.</summary>
    [Test]
    public async Task RetryReportsPhaseWithoutPayload()
    {
        var failure = new ServerCallException(FrameStatus.Unavailable, "private key name") { RefusedBeforeAppend = true };
        var report = RangeHandoffEvents.DescribeRetry("transfer", 53, failure);
        _ = await Assert.That(report).IsEqualTo("transfer@53:Unavailable beforeAppend=True");
    }

    /// <summary>A transient read failure must never be treated as an absent participant record.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The worker reads the participants out of order.</exception>
    /// <exception cref="IOException">The simulated source fails its first read to exercise the retry path.</exception>
    [Test]
    public async Task TenureLossJoinsRetryingSender(CancellationToken token)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var catalog = Reserve();
        using var term = CancellationTokenSource.CreateLinkedTokenSource(token);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var targetReads = 0;
        var reads = 0;
        var stopped = false;
        var peers = new RangeHandoffDriver.Peers(
            ReadAsync,
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _) => throw new InvalidOperationException(),
            static (_, _) => throw new InvalidOperationException());
        var worker = new RangeHandoffWorker(clock, "a", 0, peers);
        var running = worker.RunAsync(() => catalog, static () => new CatalogHandoffLoad.Sample(HandoffPressure.Foreground), term.Token);
        _ = await Assert.That(reads).IsEqualTo(1);
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Task.WhenAny(entered.Task, running).WaitAsync(token);
        await term.CancelAsync();
        await running;
        _ = await Assert.That(targetReads).IsEqualTo(2);
        _ = await Assert.That(reads).IsEqualTo(2);
        _ = await Assert.That(stopped).IsTrue();
        return;

        async Task<RangeTransferRecord?> ReadAsync(Guid group, RangeTransferIdentity id, CancellationToken cancellation)
        {
            if (group == Target && id == Identity)
            {
                targetReads++;
                return null;
            }

            if (group != Source || id != Identity || targetReads != reads + 1)
                throw new InvalidOperationException();

            if (++reads == 1)
                throw new IOException("Leader unavailable.");

            entered.SetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, cancellation);
                return null;
            }
            finally
            {
                stopped = true;
            }
        }
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogNodeIdentity Node(string name) => new(
        name,
        Id(name[0]),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static CatalogGroupPlacement Placement(Guid group, Guid operation, ulong revision) => new(
        new CatalogGroupPlan(operation, group, "a", ["a", "b", "c"]),
        revision,
        new CatalogGroupProof(group, operation, 2, 2, 1),
        revision + 1);

    private static CatalogCheckpoint Reserve(RangeChange? change = null)
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
        var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var groups = new CatalogGroupDirectory([Placement(Source, Id(15), 2), Placement(Target, Id(16), 4)], membership, 8);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
        var state = new CatalogCheckpoint(Cluster, 8, membership) { Groups = groups, Ranges = new RangeCatalogState(8, [Parent], metadata) };
        return RangeDecisionLedger.Apply(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, 8, change ?? Change), 9, 2);
    }

    private static RangeChange Split() => Change with
    {
        Successors =
        [
            Parent with { Id = Id(101), Epoch = 2, End = 1UL << 63 },
            Parent with { Id = Id(102), Epoch = 2, Start = 1UL << 63 },
        ],
    };
}
