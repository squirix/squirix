using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks the peer protocol's distinction between temporary overload and hard handoff faults.</summary>
public sealed class CatalogHandoffPeerClientTests
{
    /// <summary>A pending apply leaves the activation eligible for retry, while a different resource error still surfaces.</summary>
    /// <param name="pendingApply">Whether the participant reported temporary overload.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    [Timeout(10_000)]
    public async Task OnlyTemporaryOverloadCanRetry(bool pendingApply, CancellationToken token)
    {
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        var client = new CatalogHandoffPeerClient("coordinator", new StaticLeaderTable("coordinator"), pool, new UnexpectedLocalCall(), TimeProvider.System);
        var cluster = Guid.NewGuid();
        var target = Guid.NewGuid();
        var members = CatalogMembership.Bootstrap(new GenesisManifest(1, cluster, [Node(NativePeerFixture.Node), Node("node-c"), Node("node-d")]), 1);
        var plan = new CatalogGroupPlan(Guid.NewGuid(), target, NativePeerFixture.Node, [NativePeerFixture.Node, "node-c", "node-d"]);
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 2, null, 0)], members, 2);
        var activate = new HandoffPeerRequest
        {
            Step = HandoffPeerStep.Activate,
            Cluster = cluster,
            Intent = new HandoffInterval(0, Guid.NewGuid(), target, 1, 3, 4, null, null),
            Freeze = new HandoffLogPosition(8, 2),
            Ready = new HandoffLogPosition(9, 2),
            Decision = 5,
            Digest = new string('A', 64),
        };

        var outcome = client.SendAsync(groups, activate, token);
        await using var stream = await remote.AcceptTlsAsync(token);
        _ = await Assert.That((await NativePeerFixture.ReadAsync(stream, token)).Operation).IsEqualTo(PeerOperation.SlotHandoff);
        var response = BinaryResponse.FromError(pendingApply
            ? ServerOpContract.TooManyRequests("replica_apply_pending")
            : ServerOpContract.JournalDiskQuota());
        var payload = response.Payload!.ToByteArray();
        var header = GC.AllocateUninitializedArray<byte>(PeerFrames.ReplyBytes);
        PeerFrames.WriteReply(header, Unsafe.BitCast<FrameStatus, int>(response.Status), payload.Length);
        await stream.WriteAsync(header, token);
        await stream.WriteAsync(payload, token);

        if (pendingApply)
            _ = await Assert.That(await outcome.WaitAsync(token)).IsNull();
        else
            _ = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(outcome, TimeSpan.FromSeconds(5), TimeProvider.System, token);
    }

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));

    private sealed class UnexpectedLocalCall : IHandoffPeerHandler
    {
        public Task<HandoffPeerReceipt?> ExecuteAsync(string peer, HandoffPeerRequest request, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("The activation must go through the remote peer channel.");
    }
}
