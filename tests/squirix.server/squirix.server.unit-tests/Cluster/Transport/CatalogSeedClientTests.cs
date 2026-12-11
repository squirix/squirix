using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Transport;

/// <summary>Exercises fallback between authenticated catalog seed endpoints.</summary>
public sealed class CatalogSeedClientTests
{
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
