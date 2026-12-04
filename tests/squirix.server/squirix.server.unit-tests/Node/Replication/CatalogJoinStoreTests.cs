using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the durable outbound join identity across process-lifetime boundaries.</summary>
public sealed class CatalogJoinStoreTests
{
    /// <summary>The same pending request survives loss of the admission reply and is bound to the returned receipt.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RestoresExactRequestAndReceipt(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-join-recovery");
        var manifest = Manifest();
        var configured = Node("d", Guid.Empty);
        CatalogJoinRequest first;
        using (var held = DataDirectoryLock.Acquire(directory))
            first = await new CatalogJoinStore(directory).PrepareAsync(manifest.ClusterId, configured, token);

        var persisted = new CatalogJoinStore(directory);
        CatalogJoinReceipt completed;
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, new CatalogAdmission(first.Node, first.OperationId, 12), manifest);
        using (var held = DataDirectoryLock.Acquire(directory))
        {
            _ = await Assert.That(await persisted.ReadReceiptAsync(token)).IsNull();
            var retried = await persisted.PrepareAsync(manifest.ClusterId, configured, token);
            _ = await Assert.That(retried).IsEqualTo(first);
            completed = await persisted.CompleteAsync(reply, token);
        }

        using var recovered = DataDirectoryLock.Acquire(directory);
        var receipt = await new CatalogJoinStore(directory).ReadReceiptAsync(token);
        _ = await Assert.That(receipt!.Admission).IsEqualTo(completed.Admission);
        _ = await Assert.That(receipt.Digest).IsEqualTo(CatalogGenesisStore.ComputeDigest(manifest.Canonicalize()));
        _ = await Assert.That(receipt.Admission.Revision).IsEqualTo(12UL);
    }

    /// <summary>Conflicting cluster identities, attempts, addresses and incarnations do not change the volume.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RefusesConflictingJoinIdentity(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-join-conflict");
        using var held = DataDirectoryLock.Acquire(directory);
        var store = new CatalogJoinStore(directory);
        var manifest = Manifest();
        var configured = Node("d", Guid.Empty);
        var pending = await store.PrepareAsync(manifest.ClusterId, configured, token);
        var receipt = new CatalogAdmission(pending.Node, pending.OperationId, 12);
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, receipt, manifest);
        var foreign = reply with { Manifest = manifest with { ClusterId = Id(11) } };

        await RejectAsync(store.PrepareAsync(Id(11), configured, token), token);
        await RejectAsync(store.PrepareAsync(manifest.ClusterId, Node("e", Guid.Empty), token), token);
        await RejectAsync(store.PrepareAsync(manifest.ClusterId, configured with { PeerAddress = new Uri("https://other.example:5100") }, token), token);
        await RejectAsync(store.CompleteAsync(foreign, token), token);
        await RejectAsync(new CatalogGenesisStore(directory).AuthorizeAsync("a", manifest, token), token);
        _ = await Assert.That(await store.ReadReceiptAsync(token)).IsNull();

        _ = await store.CompleteAsync(reply, token);
        await RejectAsync(store.CompleteAsync(reply with { Admission = receipt with { Revision = 13 } }, token), token);
        await RejectAsync(store.CompleteAsync(reply with { Admission = receipt with { Node = pending.Node with { Incarnation = Id(12) } } }, token), token);
        _ = await Assert.That((await store.ReadReceiptAsync(token))!.Admission).IsEqualTo(receipt);
        _ = await Assert.That(await store.PrepareAsync(manifest.ClusterId, configured, token)).IsEqualTo(pending);
    }

    private static async Task RejectAsync(Task attempt, CancellationToken token) =>
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(attempt, TimeSpan.FromSeconds(10), TimeProvider.System, token);

    private static GenesisManifest Manifest() => new(1, Id(10), [Node("a", Id(1)), Node("b", Id(2)), Node("c", Id(3))]);

    private static CatalogNodeIdentity Node(string node, Guid incarnation) => new(
        node,
        incarnation,
        new Uri($"https://{node}.example:5100"),
        new Uri($"tcp://{node}.example:6000"),
        new Uri($"rediss://{node}.example:7200"));

    private static Guid Id(int index) => new(index, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
