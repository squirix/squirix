using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Only applied reservations can be resumed by the metadata worker.</summary>
public sealed class RangeHandoffWorkerTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly RangeRoute Successor = Parent with { Id = Id(5), Owner = Target, Epoch = 2 };
    private static readonly RangeChange Change = new(Id(6), Id(7), 1, 1, [Parent], [Successor]);
    private static readonly RangeTransferIdentity Identity = RangeHandoffProof.Identity(Cluster, Change);

    /// <summary>A transient read failure must never be treated as an absent participant record.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RetriesUnavailableAndJoinsSenderOnTenureLoss(CancellationToken token)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var catalog = Reserve();
        using var term = CancellationTokenSource.CreateLinkedTokenSource(token);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int reads = 0;
        bool stopped = false;
        var peers = new RangeHandoffDriver.Peers(ReadAsync, (_, _, _) => throw new InvalidOperationException(),
            (_, _) => throw new InvalidOperationException(), (_, _) => throw new InvalidOperationException());
        var worker = new RangeHandoffWorker(clock, "a", 0, peers);
        var running = worker.RunAsync(() => catalog, () => HandoffPressure.Foreground, term.Token);
        _ = await Assert.That(reads).IsEqualTo(1);
        clock.Advance(TimeSpan.FromSeconds(1));
        await Task.WhenAny(entered.Task, running).WaitAsync(token);
        await term.CancelAsync();
        await running;
        _ = await Assert.That(reads).IsEqualTo(2);
        _ = await Assert.That(stopped).IsTrue();

        async Task<RangeTransferRecord?> ReadAsync(Guid group, RangeTransferIdentity id, CancellationToken cancellation)
        {
            if (group != Source || id != Identity)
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

    /// <summary>Committed aborts still need cleanup, while a released reservation is terminal.</summary>
    [Test]
    public async Task ResumesOnlyOutstandingCatalogWork()
    {
        var reserved = Reserve();
        var pending = RangeHandoffWorker.Pending(reserved);
        _ = await Assert.That(pending.Count).IsEqualTo(1);
        _ = await Assert.That(pending[0]).IsEqualTo(new RangeBatchScheduler.Work(Identity, RangeBatchScheduler.Phase.Frozen));
        var aborted = RangeDecisionLedger.Apply(reserved, new(RangeCatalogAction.Abort, 9, Change), 10, 3);
        _ = await Assert.That(RangeHandoffWorker.Pending(aborted)[0].Phase).IsEqualTo(RangeBatchScheduler.Phase.Decided);
        var ranges = aborted.Ranges!;
        var metadata = ranges.Metadata with { Decisions = [ranges.Metadata.Decisions[0] with { Released = 11 }] };
        var released = aborted with { Ranges = ranges with { Metadata = metadata } };
        _ = await Assert.That(RangeHandoffWorker.Pending(released).Count).IsEqualTo(0);
        _ = await Assert.That(RangeHandoffWorker.Pending(reserved with { Ranges = null }).Count).IsEqualTo(0);
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private static CatalogCheckpoint Reserve()
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
        var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var groups = new CatalogGroupDirectory([Placement(Source, Id(15), 2), Placement(Target, Id(16), 4)], membership, 8);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
        var state = new CatalogCheckpoint(Cluster, 8, null, membership) { Groups = groups, Ranges = new RangeCatalogState(8, [Parent], metadata) };
        return RangeDecisionLedger.Apply(state, new(RangeCatalogAction.Reserve, 8, Change), 9, 2);
    }

    private static CatalogGroupPlacement Placement(Guid group, Guid operation, ulong revision) =>
        new(new CatalogGroupPlan(operation, group, "a", ["a", "b", "c"]), revision,
            new CatalogGroupProof(group, operation, 2, 2, 1), revision + 1);

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Id(name[0]), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
}
