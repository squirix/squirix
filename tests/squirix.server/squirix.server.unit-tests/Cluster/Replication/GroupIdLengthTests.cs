using System;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Directory limits apply to encoded group identifiers independently of catalog node names.</summary>
[Immutable]
public sealed class GroupIdLengthTests
{
    private const int FileNameLimit = 255;
    private const int NodeLimit = 128;

    /// <summary>Only the actual group identifier needs to fit the directory segment.</summary>
    [Test]
    public async Task EncodedSegmentAtLimitFitsFileName()
    {
        var limit = GroupStoragePaths.MaxGroupIdUtf8Bytes;
        _ = await Assert.That(limit).IsEqualTo(125);
        var id = new string('a', limit);
        var segment = GroupStoragePaths.EncodeGroupSegment(id);
        _ = await Assert.That(segment.Length).IsLessThanOrEqualTo(FileNameLimit);
        _ = await Assert.That(GroupStoragePaths.GetGroupDirectory("data", id)).EndsWith(segment);
        _ = await Assert.That(GroupStoragePaths.EncodeGroupSegment(id + "a").Length).IsGreaterThan(FileNameLimit);
        _ = await Assert.That(static () => GroupStoragePaths.GetGroupDirectory("data", new string('a', GroupStoragePaths.MaxGroupIdUtf8Bytes + 1)))
            .Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>Each accented character uses two bytes before hex encoding.</summary>
    [Test]
    public async Task CountsUtf8BytesNotCharacters()
    {
        var id = new string('é', GroupStoragePaths.MaxGroupIdUtf8Bytes / 2);
        _ = await Assert.That(GroupStoragePaths.GetGroupDirectory("data", id)).EndsWith(GroupStoragePaths.EncodeGroupSegment(id));
        _ = await Assert.That(static () => GroupStoragePaths.GetGroupDirectory("data", new string('é', (GroupStoragePaths.MaxGroupIdUtf8Bytes / 2) + 1)))
            .Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>Local node names follow the identity limit independently of replication.</summary>
    /// <param name="clustered">Whether to validate a dynamic cluster bootstrap.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task LocalNodeUsesIdentityLimit(bool clustered)
    {
        var options = new SquirixServerOptions
        {
            NodeId = new string('a', NodeLimit),
            GenesisManifestPath = clustered ? "genesis.json" : null,
            ReplicaCount = clustered ? 3 : 1,
            PersistenceEnabled = clustered,
            ReplicationEnabled = clustered,
            AutomaticFailoverEnabled = clustered,
            QuorumReadsEnabled = clustered,
        };
        _ = await Assert.That(options.TryValidate(out _)).IsTrue();
        options.NodeId += "a";
        _ = await Assert.That(options.TryValidate(out var errors)).IsFalse();
        _ = await Assert.That(errors).Contains(static error => error.Contains("NodeId", StringComparison.Ordinal));
    }

    /// <summary>Admission validates peer identities in characters even for multibyte names.</summary>
    [Test]
    public async Task PeerUsesIdentityLimit()
    {
        var id = new string('é', NodeLimit);
        _ = await Assert.That(CatalogNodeIdentity.IsValidNodeId(id)).IsTrue();
        _ = await Assert.That(CatalogNodeIdentity.IsValidNodeId(id + "é")).IsFalse();
    }
}
