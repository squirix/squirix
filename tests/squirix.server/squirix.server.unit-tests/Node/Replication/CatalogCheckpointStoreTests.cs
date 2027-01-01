using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises encoded catalog checkpoint recovery and the refusal of stale durable state.</summary>
public sealed class CatalogCheckpointStoreTests
{
    private static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    /// <summary>Recovery sees the newest committed revision and retains neighboring range epochs.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RecoveryRestoresCommittedMap(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-recovery");
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        _ = await Assert.That(await store.ReadAsync(cancellationToken)).IsNull();

        var first = Initial(Cluster);
        await store.WriteAsync(first, cancellationToken);
        var routes = first.Ranges!.Routes;
        var replacement = routes[1] with { Id = Id(60), Owner = routes[2].Owner, Epoch = 2 };
        var change = new RangeChange(Id(61), Id(62), 1, 1, [routes[1]], [replacement]);
        var reserved = RangeDecisionLedger.Apply(first, new RangeCatalogCommand(RangeCatalogAction.Reserve, 18, change), 19, 1);
        var decided = RangeDecisionLedger.Apply(
            reserved,
            new RangeCatalogCommand(RangeCatalogAction.Commit, 19, change, new HandoffLogPosition(4, 2), new HandoffLogPosition(8, 2), new string('a', 64)),
            20,
            1);
        var next = RangeDecisionLedger.Apply(decided, new RangeCatalogCommand(RangeCatalogAction.Publish, 20, change, Decision: 20, Applied: new HandoffLogPosition(9, 2)), 21, 1);
        await store.WriteAsync(next, cancellationToken);

        var recovered = await new CatalogCheckpointStore(directory, rangeFormat: true).ReadAsync(cancellationToken);
        _ = await Assert.That(recovered!.ClusterId).IsEqualTo(Cluster);
        _ = await Assert.That(recovered.Ranges!.Revision).IsEqualTo(21UL);
        _ = await Assert.That(recovered.Ranges.Routes.Length).IsEqualTo(3);
        _ = await Assert.That(recovered.Ranges.Routes[0]).IsEqualTo(routes[0]);
        _ = await Assert.That(recovered.Ranges.Routes[1]).IsEqualTo(replacement);
        _ = await Assert.That(recovered.Ranges.Routes[2]).IsEqualTo(routes[2]);
    }

    /// <summary>Recovery refuses a checkpoint whose payload was changed without a matching checksum.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RefusesCorruptCheckpoint(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-checksum");
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        await store.WriteAsync(Initial(Cluster), cancellationToken);
        var path = Path.Join(directory, CatalogCheckpointStore.FirstName);
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken);

        bytes[^5] ^= 1;
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(store.ReadAsync(cancellationToken), TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
    }

    /// <summary>Stale revisions and foreign cluster checkpoints leave committed bytes untouched.</summary>
    /// <param name="foreign">Whether the rejected replacement comes from another cluster.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RefusesIncompatibleCheckpoint(bool foreign, CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-refusal");
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        var first = Initial(Cluster);
        await store.WriteAsync(first, cancellationToken);
        var path = Path.Join(directory, CatalogCheckpointStore.FirstName);
        var original = await File.ReadAllBytesAsync(path, cancellationToken);

        var invalid = foreign ? Initial(Target) with { Revision = 21 } : first;
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(store.WriteAsync(invalid, cancellationToken), TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);

        var persisted = await File.ReadAllBytesAsync(path, cancellationToken);
        _ = await Assert.That(persisted.AsSpan().SequenceEqual(original)).IsTrue();
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogCheckpoint Initial(Guid cluster) =>
        RangeHostingManifest.CreateReady(RangeHostingManifest.Create(cluster, [Node(1), Node(2), Node(3)])) with { Revision = 18 };

    private static CatalogNodeIdentity Node(int index) => new(
        $"node-{index}",
        Id(30 + index),
        new Uri($"https://node-{index}:5100"),
        new Uri($"https://node-{index}:6100"),
        new Uri($"rediss://node-{index}:7100"));
}
