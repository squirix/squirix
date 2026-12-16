using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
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
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    /// <summary>Recovery sees the newest committed revision and retains neighboring slot epochs.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RecoveryRestoresCommittedMap(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-recovery");
        var store = new CatalogCheckpointStore(directory);
        _ = await Assert.That(await store.ReadAsync(cancellationToken)).IsNull();

        var first = Initial();
        await store.WriteAsync(first, cancellationToken);
        var next = first.Slots!.Move(5000, first.Slots.Find(5000), Target, 21);
        await store.WriteAsync(new CatalogCheckpoint(Cluster, next), cancellationToken);

        var recovered = await new CatalogCheckpointStore(directory).ReadAsync(cancellationToken);
        _ = await Assert.That(recovered!.ClusterId).IsEqualTo(Cluster);
        _ = await Assert.That(recovered.Slots!.Revision).IsEqualTo(21UL);
        _ = await Assert.That(recovered.Slots.Ranges.AsSpan().SequenceEqual(next.Ranges.AsSpan())).IsTrue();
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
        var store = new CatalogCheckpointStore(directory);
        var first = Initial();
        await store.WriteAsync(first, cancellationToken);
        var path = Path.Join(directory, CatalogCheckpointStore.FirstName);
        var original = await File.ReadAllBytesAsync(path, cancellationToken);

        var invalid = foreign
            ? new CatalogCheckpoint(Target, first.Slots!.Move(5000, first.Slots.Find(5000), Target, 21))
            : first;
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(store.WriteAsync(invalid, cancellationToken), TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);

        var persisted = await File.ReadAllBytesAsync(path, cancellationToken);
        _ = await Assert.That(persisted.AsSpan().SequenceEqual(original)).IsTrue();
    }

    /// <summary>Recovery refuses a checkpoint whose slot epoch was changed without a matching checksum.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RefusesCorruptCheckpoint(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-checksum");
        var store = new CatalogCheckpointStore(directory);
        await store.WriteAsync(Initial(), cancellationToken);
        var path = Path.Join(directory, CatalogCheckpointStore.FirstName);
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken);

        bytes[^5] ^= 1;
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(store.ReadAsync(cancellationToken), TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
    }

    private static CatalogCheckpoint Initial() => new(Cluster, new CatalogSlotMap(20, [new CatalogSlotRange(0, 16384, Source, 1)]));
}
