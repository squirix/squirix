using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Check participant evidence with a retained coordinator and across coordinator changes.</summary>
public sealed class RangeHandoffDriverTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly RangeRoute Successor = Parent with { Id = Id(5), Owner = Target, Epoch = 2 };
    private static readonly RangeChange Change = new(Id(6), Id(7), 1, 1, [Parent], [Successor]);

    private static readonly RangeTransferIdentity Identity = RangeHandoffProof.Identity(Cluster, Change);

    /// <summary>A different fence in the second receipt must stop the window before any subsequent append.</summary>
    /// <param name="badProof">Whether to provide inconsistent evidence.</param>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task BoundedReadsAndDurablePrefix(bool badProof, CancellationToken token)
    {
        var run = new Run { Bytes = new byte[(4 * HandoffFields.ImageChunkBytes) + 1], Drop = RangeTransferStep.Chunk };
        for (var i = 0; i < 5; i++)
            run.Bytes[i * HandoffFields.ImageChunkBytes] = byte.CreateTruncating(i + 1);
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(run.StepAsync(token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(run.Chunks).IsEqualTo(1);
        if (badProof)
        {
            run.WrongBarrier = true;
            var error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(run.StepAsync(token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
            _ = await Assert.That(run.Chunks).IsEqualTo(2);
            _ = await Assert.That(run.Decision.Decision).IsEqualTo(0UL);
            _ = await Assert.That(run.Catalog.Ranges!.Routes[0]).IsEqualTo(Parent);
            run.WrongBarrier = false;
        }

        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(run.Chunks).IsEqualTo(5);
        _ = await Assert.That(run.Decision.Decision).IsEqualTo(0UL);
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(run.Decision.Decision).IsGreaterThan(0UL);
        _ = await Assert.That(run.Decision.Aborted).IsFalse();
    }

    /// <summary>Both reads start before the first reply, but no freeze may precede the target proof.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ConcurrentReadsRequireBothReplies(CancellationToken token)
    {
        var target = new TaskCompletionSource<RangeTransferRecord?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var run = new Run { TargetReply = target.Task };
        var step = run.StepAsync(token);
        var sourceStarted = run.SourceReads;
        var completed = step.IsCompleted;
        var frozen = run.Frozen;
        target.SetResult(null);
        _ = await Assert.That(await step).IsTrue();
        _ = await Assert.That(sourceStarted).IsEqualTo(1);
        _ = await Assert.That(completed).IsFalse();
        _ = await Assert.That(frozen).IsFalse();
        _ = await Assert.That(run.Frozen).IsTrue();
    }

    /// <summary>A late target can rely on a completed local retirement only for the same committed transfer.</summary>
    [Test]
    public async Task LaggingTargetNeedsAppliedRetirement()
    {
        var freeze = new RangeTransferRecord(Identity, new HandoffLogPosition(2, 1), RangeTransferStep.Freeze, new HandoffLogPosition(2, 1), 0, ReplicaTargetStageDigest.Empty);
        var activation = new RangeTransferRecord(
            Identity,
            new HandoffLogPosition(5, 2),
            RangeTransferStep.Activate,
            freeze.Position,
            1,
            new string('A', 64),
            Seal: new HandoffLogPosition(4, 2),
            Decision: new HandoffLogPosition(8, 3));
        var retired = freeze with
        {
            Step = RangeTransferStep.Retire,
            Position = new HandoffLogPosition(7, 3),
            Decision = activation.Decision,
            Seal = activation.Seal,
            Publication = new HandoffLogPosition(10, 3),
        };
        _ = await Assert.That(RangeHandoffProof.CoversActivation(freeze, activation, 2)).IsTrue();
        _ = await Assert.That(RangeHandoffProof.CoversActivation(retired, activation, 7)).IsTrue();
        _ = await Assert.That(RangeHandoffProof.CoversActivation(retired, activation, 6)).IsFalse();
        _ = await Assert.That(RangeHandoffProof.CoversActivation(retired with { Decision = new HandoffLogPosition(8, 4) }, activation, 7)).IsFalse();
        _ = await Assert.That(RangeHandoffProof.CoversActivation(retired with { Seal = new HandoffLogPosition(4, 3) }, activation, 7)).IsFalse();
        _ = await Assert.That(RangeHandoffProof.CoversActivation(retired with { Step = RangeTransferStep.ReleaseFence }, activation, 7)).IsFalse();
    }

    /// <summary>A frozen copy that outgrew its reservation reopens only after a catalog abort and participant cleanup.</summary>
    /// <param name="target">Target of the operation.</param>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OverflowAfterFreezeAbortsAndReleases(bool target, CancellationToken token)
    {
        var run = new Run { OverLimit = !target, StageFull = target };
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(run.Decision.Aborted).IsTrue();
        _ = await Assert.That(run.Decision.Released).IsEqualTo(0UL);
        _ = await Assert.That(run.Chunks).IsEqualTo(0);
        for (var step = 0; step < 3; step++)
            _ = await Assert.That(await run.StepAsync(token)).IsTrue();

        _ = await Assert.That(run.Decision.Released).IsGreaterThan(0UL);
        _ = await Assert.That(run.Decision.Published).IsEqualTo(0UL);
        _ = await Assert.That(run.Catalog.Ranges!.Routes[0]).IsEqualTo(Parent);
    }

    /// <summary>A frozen two-chunk export and the published ownership decision finish under continuous pressure.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task RecoveryDrainsAcrossCoordinatorChange(CancellationToken token)
    {
        var run = new Run
        {
            Pressure = HandoffPressure.Foreground | HandoffPressure.Cpu | HandoffPressure.Storage | HandoffPressure.Memory | HandoffPressure.Quorum,
        };
        for (var step = 0; step < 8 && run.Decision.Released == 0; step++)
            _ = await Assert.That(await run.StepAsync(token)).IsTrue();

        _ = await Assert.That(run.Chunks).IsEqualTo(2);
        _ = await Assert.That(run.Decision.Decision).IsGreaterThan(0UL);
        _ = await Assert.That(run.Decision.Released).IsGreaterThan(run.Decision.Published);
        _ = await Assert.That(run.Catalog.Ranges!.Routes[0]).IsEqualTo(Successor);
        _ = await Assert.That(await run.StepAsync(token)).IsFalse();
    }

    /// <summary>An old catalog view or foreign source proof cannot make a replacement driver acknowledge the decision.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectsCrossedAttemptAndLostDecisionRace(CancellationToken token)
    {
        var run = new Run();
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        run.Crossed = true;
        _ = await Assert.That(await run.StepAsync(token)).IsFalse();
        _ = await Assert.That(run.Chunks).IsEqualTo(0);
        run.Crossed = false;
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        run.AbortFirst = true;
        _ = await Assert.That(await run.StepAsync(token)).IsFalse();
        _ = await Assert.That(run.Decision.Aborted).IsTrue();
        for (var step = 0; step < 3; step++)
            _ = await Assert.That(await run.StepAsync(token)).IsTrue();

        _ = await Assert.That(run.Decision.Released).IsGreaterThan(0UL);
        _ = await Assert.That(run.Catalog.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(run.Decision.Published).IsEqualTo(0UL);
    }

    /// <summary>A second divergent export must abort without appending a suffix or publishing the target.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task RepeatedMismatchReleasesOnlyAfterAbort(CancellationToken token)
    {
        var run = new Run { Drop = RangeTransferStep.Chunk };
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(run.StepAsync(token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        run.DivergentExports = 2;
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(run.DivergentExports).IsEqualTo(0);
        _ = await Assert.That(run.Decision.Aborted).IsTrue();
        _ = await Assert.That(run.Decision.Released).IsEqualTo(0UL);
        for (var step = 0; step < 4 && run.Decision.Released == 0; step++)
            _ = await Assert.That(await run.StepAsync(token)).IsTrue();

        _ = await Assert.That(run.Decision.Released).IsGreaterThan(run.Decision.Decision);
        _ = await Assert.That(run.Decision.Published).IsEqualTo(0UL);
        _ = await Assert.That(run.Chunks).IsEqualTo(1);
        _ = await Assert.That(run.Catalog.Ranges!.Routes[0]).IsEqualTo(Parent);
    }

    /// <summary>A lost ACK can neither duplicate a chunk nor let a different export replace the first prefix.</summary>
    /// <param name="seal">Lose the response for the seal rather than the first chunk.</param>
    /// <param name="reuse">Retain the coordinator between steps.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task ResumesOnlyMatchingExport(bool seal, bool reuse, CancellationToken token)
    {
        var run = new Run { KeepCoordinator = reuse };
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        run.Drop = seal ? RangeTransferStep.Seal : RangeTransferStep.Chunk;
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(run.StepAsync(token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        run.DivergentExports = 1;
        _ = await Assert.That(await run.StepAsync(token)).IsFalse();
        _ = await Assert.That(run.DivergentExports).IsEqualTo(0);
        _ = await Assert.That(run.Chunks).IsEqualTo(seal ? 2 : 1);

        _ = await Assert.That(run.Decision.Decision).IsEqualTo(0UL);
        _ = await Assert.That(run.Catalog.Ranges!.Routes[0]).IsEqualTo(Parent);
        for (var step = 0; step < 8 && run.Decision.Released == 0; step++)
            _ = await Assert.That(await run.StepAsync(token)).IsTrue();

        _ = await Assert.That(run.Decision.Released).IsGreaterThan(0UL);
        _ = await Assert.That(run.Catalog.Ranges.Routes[0]).IsEqualTo(Successor);
        _ = await Assert.That(run.Chunks).IsEqualTo(2);
        _ = await Assert.That(await run.StepAsync(token)).IsFalse();
    }

    /// <summary>Only a coordinator that verified the seal can avoid a second export after fresh participant reads.</summary>
    /// <param name="reuse">Retain the coordinator between steps.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task VerifiedSealRequiresCurrentProofs(bool reuse, CancellationToken token)
    {
        var run = new Run { KeepCoordinator = reuse };
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(run.Exports).IsEqualTo(1);
        run.Crossed = true;
        _ = await Assert.That(await run.StepAsync(token)).IsFalse();
        _ = await Assert.That(run.Decision.Decision).IsEqualTo(0UL);
        run.Crossed = false;
        _ = await Assert.That(await run.StepAsync(token)).IsTrue();
        _ = await Assert.That(run.Exports).IsEqualTo(reuse ? 1 : 2);
        _ = await Assert.That(run.Decision.Decision).IsGreaterThan(0UL);
        _ = await Assert.That(run.Decision.Aborted).IsFalse();
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private sealed class Run
    {
        private readonly RangeTransferReplay _source = new(Cluster, Source, 1);
        private readonly RangeTransferReplay _target = new(Cluster, Target, 1);
        private RangeHandoffDriver? _driver;

        internal bool AbortFirst { get; set; }

        internal byte[] Bytes { get; init; } = new byte[HandoffFields.ImageChunkBytes + 1];

        internal CatalogCheckpoint Catalog { get; private set; } = Reserve();

        internal int Chunks { get; private set; }

        internal bool Crossed { get; set; }

        internal RangeDecision Decision => Catalog.Ranges!.Metadata.Decisions[0];

        internal int DivergentExports { get; set; }

        internal RangeTransferStep? Drop { get; set; }

        internal int Exports { get; private set; }

        internal bool Frozen => _source.Latest(Identity.Attempt)?.Step == RangeTransferStep.Freeze;

        internal bool KeepCoordinator { get; init; }

        internal bool OverLimit { get; init; }

        internal HandoffPressure Pressure { get; init; }

        internal int SourceReads { get; private set; }

        internal bool StageFull { get; init; }

        internal Task<RangeTransferRecord?>? TargetReply { get; init; }

        internal bool WrongBarrier { get; set; }

        internal Task<bool> StepAsync(CancellationToken token)
        {
            var peers = new RangeHandoffDriver.Peers(
                ReadAsync,
                AppendAsync,
                DecideAsync,
                (_, _) =>
                {
                    Exports++;
                    if (OverLimit)
                        throw new RangeExportLimitException();
                    var bytes = Bytes;
                    if (DivergentExports > 0)
                    {
                        DivergentExports--;
                        bytes = [.. Bytes];
                        bytes[0] = 15;
                    }

                    return Task.FromResult<Stream>(new MemoryStream(bytes, false));
                });
            var scheduler = new RangeBatchScheduler(TimeProvider.System);
            scheduler.Observe(false, Pressure);
            var driver = _driver ?? new RangeHandoffDriver(scheduler, "a", peers);
            if (KeepCoordinator)
                _driver = driver;
            var phase = Decision.Decision == 0 ? RangeBatchScheduler.Phase.Frozen : RangeBatchScheduler.Phase.Decided;
            return driver.AdvanceAsync(Catalog, [new RangeBatchScheduler.Work(Identity, phase)], token);
        }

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

        private static CatalogCheckpoint Reserve()
        {
            var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
            var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
            var groups = new CatalogGroupDirectory([Placement(Source, Id(15), 2), Placement(Target, Id(16), 4)], membership, 8);
            var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
            var state = new CatalogCheckpoint(Cluster, 8, membership) { Groups = groups, Ranges = new RangeCatalogState(8, [Parent], metadata) };
            return RangeDecisionLedger.Apply(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, 8, Change), 9, 2);
        }

        private Task<RangeTransferRecord> AppendAsync(RangeTransferRecord command, bool precopy, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            if (StageFull && command.Step == RangeTransferStep.Chunk)
                throw new RangeExportLimitException();
            var log = command.Group == Source ? _source : _target;
            var stamp = new HandoffLogPosition(Math.Max(log.Last.Index, 2UL) + 1, 3);
            var committed = command with
            {
                Position = stamp,
                Freeze = command.Step == RangeTransferStep.Freeze ? stamp : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? stamp : command.Seal,
            };
            if (!RangeHandoffProof.Matches(Decision, committed, true))
                throw new InvalidDataException("The attempted participant step has no reservation.");

            log.Append(committed.Encode(), stamp);
            if (committed.Step == RangeTransferStep.Chunk)
                Chunks++;
            if (Drop == committed.Step)
            {
                Drop = null;
                throw new IOException("Lost response after apply.");
            }

            return WrongBarrier && committed.Step == RangeTransferStep.Chunk
                ? Task.FromResult(committed with { Freeze = committed.Freeze with { Term = committed.Freeze.Term + 1 } })
                : Task.FromResult(committed);
        }

        private Task<CatalogCheckpoint> DecideAsync(CatalogLogCommand command, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            if (AbortFirst)
            {
                AbortFirst = false;
                Catalog = RangeDecisionLedger.Apply(Catalog, new RangeCatalogCommand(RangeCatalogAction.Abort, Catalog.Revision, Change), Catalog.Revision + 1, 3);
            }

            Catalog = RangeDecisionLedger.Apply(Catalog, command.Range!, Catalog.Revision + 1, 3);
            return Task.FromResult(Catalog);
        }

        private Task<RangeTransferRecord?> ReadAsync(Guid group, RangeTransferIdentity id, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            if (group == Target && TargetReply != null)
                return TargetReply;
            if (group == Source)
                SourceReads++;
            var latest = (group == Source ? _source : _target).Latest(id.Attempt);
            if (Crossed && latest != null)
                latest = latest with { Identity = id with { Attempt = Id(99) } };
            return Task.FromResult(latest);
        }
    }
}
