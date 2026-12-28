using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Transport;

/// <summary>Exercises fallback between authenticated catalog seed endpoints.</summary>
public sealed class CatalogSeedClientTests
{
    /// <summary>A follower refers an applicant to the replacement voter without changing genesis.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(10_000)]
    public async Task FollowerRefersToReplacementVoter(CancellationToken token)
    {
        using var seed = new NativePeerFixture();
        using var replacement = new NativePeerFixture("node-c");
        var cluster = Guid.NewGuid();
        var first = Identity(NativePeerFixture.Node, new Uri($"https://{seed.Endpoint}"));
        var next = Identity("node-c", new Uri($"https://{replacement.Endpoint}"));
        var second = Identity("node-d", new Uri("https://localhost:7101"));
        var retired = Identity("node-e", new Uri("https://localhost:7102"));
        var manifest = new GenesisManifest(1, cluster, [first, second, retired]);
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var admission = new CatalogJoinRequest(cluster, Guid.NewGuid(), CatalogMembership.AdmissionVersion, next);
        var current = new CatalogCheckpoint(cluster, 3, membership.ApplyAdmission(admission, next.NodeId, 2).Membership)
        {
            MetadataVoting = new CatalogMetadataVoting(3, 2, [first.NodeId, next.NodeId, second.NodeId], new string('a', 64)),
        };
        var client = new CatalogSeedClient(seed.Material, TimeProvider.System);
        var applicant = Identity("node-a", new Uri("https://localhost:7103"));
        var request = new CatalogJoinRequest(cluster, Guid.NewGuid(), CatalogMembership.AdmissionVersion, applicant);
        var joining = client.JoinAnyAsync([(first.NodeId, first.PeerAddress)], request, token);
        await ReplyAsync(seed, CatalogJoinReply.Redirect(manifest, current), token);
        await ReplyAsync(replacement, new CatalogJoinReply(CatalogJoinStatus.Accepted, new CatalogAdmission(applicant, request.OperationId, 4), manifest), token);
        _ = await Assert.That((await joining).Status).IsEqualTo(CatalogJoinStatus.Accepted);
    }

    /// <summary>An invalid reply does not hide the next seed's admission result.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(10_000)]
    public async Task InvalidReplyFallsBackToNextSeed(CancellationToken token)
    {
        using var first = new NativePeerFixture();
        using var second = new NativePeerFixture("node-c");
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(5));

        var client = new CatalogSeedClient(first.Material, TimeProvider.System);
        var node = new CatalogNodeIdentity("node-a", Guid.NewGuid(), new Uri("https://localhost:7100"), new Uri("https://localhost:7200"), new Uri("rediss://localhost:7300"));
        var request = new CatalogJoinRequest(Guid.NewGuid(), Guid.NewGuid(), CatalogMembership.AdmissionVersion, node);
        var reply = new CatalogJoinReply(CatalogJoinStatus.Rejected, null, null);
        var joining = client.JoinAnyAsync(
            [(NativePeerFixture.Node, new Uri($"https://{first.Endpoint}")), ("node-c", new Uri($"https://{second.Endpoint}"))],
            request,
            deadline.Token);
        await ReplyAsync(first, null, deadline.Token);
        await ReplyAsync(second, reply, deadline.Token);

        _ = await Assert.That((await joining).Status).IsEqualTo(CatalogJoinStatus.Rejected);
    }

    private static CatalogNodeIdentity Identity(string id, Uri peer) =>
        new(id, Guid.NewGuid(), peer, new Uri($"https://{id}.example:7200"), new Uri($"rediss://{id}.example:7300"));

    private static async Task ReplyAsync(NativePeerFixture peer, CatalogJoinReply? reply, CancellationToken token)
    {
        await using var stream = await peer.AcceptCatalogTlsAsync(token);
        _ = await CatalogJoinWire.ReadRequestAsync(stream, token);
        if (reply == null)
            await stream.WriteAsync(new byte[sizeof(int)], token);
        else
            await CatalogJoinWire.WriteReplyAsync(stream, reply, token);
    }
}
