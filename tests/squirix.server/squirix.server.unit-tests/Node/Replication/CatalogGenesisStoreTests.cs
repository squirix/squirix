using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks canonical genesis identity, local recovery and incompatible-volume refusal.</summary>
public sealed class CatalogGenesisStoreTests
{
    /// <summary>A conflicting manifest or local node leaves the persisted genesis file intact.</summary>
    /// <param name="wrongNode">Whether to supply a mismatched local identity.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ConflictingGenesisLeavesDiskUntouched(bool wrongNode, CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("genesis-conflict");
        var manifest = Manifest();
        var store = new CatalogGenesisStore(dir);
        _ = await store.AuthorizeAsync("a", manifest, cancellationToken);
        var path = Path.Join(dir, CatalogGenesisStore.GenesisName);
        var before = await File.ReadAllBytesAsync(path, cancellationToken);
        var changed = wrongNode ? manifest : manifest with { ClusterId = Id(11) };

        var attempted = store.AuthorizeAsync(wrongNode ? "b" : "a", changed, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(attempted, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        var after = await File.ReadAllBytesAsync(path, cancellationToken);
        _ = await Assert.That(after.AsSpan().SequenceEqual(before)).IsTrue();
    }

    /// <summary>Voters persist the same digest while recovering their own identities.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RecoversIdentityWithoutGenesisSettings(CancellationToken cancellationToken)
    {
        using var firstDir = new TempDirectory("genesis-first");
        using var secondDir = new TempDirectory("genesis-second");
        var manifest = Manifest();
        var first = await new CatalogGenesisStore(firstDir).AuthorizeAsync("a", manifest, cancellationToken);
        var second = await new CatalogGenesisStore(secondDir).AuthorizeAsync(
            "b",
            manifest with { Voters = [manifest.Voters[2], manifest.Voters[0], manifest.Voters[1]] },
            cancellationToken);
        var returned = await new CatalogGenesisStore(firstDir).AuthorizeAsync("a", null, cancellationToken);

        _ = await Assert.That(first.Digest.Length).IsEqualTo(64);
        _ = await Assert.That(first.Digest).IsEqualTo(second.Digest);
        _ = await Assert.That(first.Digest).IsEqualTo(returned.Digest);
        _ = await Assert.That(returned.LocalNodeId).IsEqualTo("a");
        _ = await Assert.That(returned.LocalIncarnation).IsEqualTo(manifest.Voters[0].Incarnation);
        _ = await Assert.That(second.LocalIncarnation).IsEqualTo(manifest.Voters[1].Incarnation);
        _ = await Assert.That(returned.Manifest.Voters[1].PeerAddress.AbsoluteUri).IsEqualTo("https://b.example:5100/");
    }

    /// <summary>Fresh directories require explicit genesis and legacy durable state cannot be reused.</summary>
    /// <param name="legacy">Whether an earlier volume already contains a ledger.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RefusesUnapprovedCreation(bool legacy, CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("genesis-volume");
        var path = Path.Join(dir, Ledger.CurrentFileName);
        if (legacy)
            await File.WriteAllBytesAsync(path, [1, 2, 3], cancellationToken);

        var attempted = new CatalogGenesisStore(dir).AuthorizeAsync("a", legacy ? Manifest() : null, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(attempted, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);

        _ = await Assert.That(File.Exists(Path.Join(dir, CatalogGenesisStore.GenesisName))).IsFalse();
        if (legacy)
        {
            byte[] expected = [1, 2, 3];
            var persisted = await File.ReadAllBytesAsync(path, cancellationToken);
            _ = await Assert.That(persisted.AsSpan().SequenceEqual(expected)).IsTrue();
        }
    }

    /// <summary>An invalid manifest with repeated voter identities is refused before publication.</summary>
    [Test]
    public void RejectsDuplicateVoters()
    {
        var manifest = Manifest();
        var repeated = manifest with { Voters = [manifest.Voters[0], manifest.Voters[0], manifest.Voters[2]] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(repeated, static value => _ = value.Canonicalize());
    }

    private static Guid Id(int index) => new(index, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static GenesisManifest Manifest() => new(1, Id(10), [Voter("a", 1), Voter("b", 2), Voter("c", 3)]);

    private static CatalogNodeIdentity Voter(string id, int incarnation) => new(
        id,
        Id(incarnation),
        new Uri($"https://{id}.example:5100"),
        new Uri($"https://{id}.example:6000"),
        new Uri($"rediss://{id}.example:7200"));
}
