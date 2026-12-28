using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Errors;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks that a disconnected client cannot establish a quorum refusal.</summary>
[ExecutionPriority(Priority.High)]
[Category("CatalogHosting")]
public sealed class DynamicPartitionHostingTests : NodeIntegrationTestBase
{
    private const string Cache = "native-partition";
    private const string Present = "partition-live-present";

    /// <summary>A connection lost before a response cannot establish minority safety.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidCastException">The TCP listener did not expose an IP endpoint.</exception>
    [Test]
    public async Task DisconnectedClientCannotProveRefusal(CancellationToken token)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        if (listener.LocalEndpoint is not IPEndPoint endpoint)
            throw new InvalidCastException();
        using var channel = new PublicBinaryChannel(new UriBuilder(Uri.UriSchemeHttps, "127.0.0.1", endpoint.Port).Uri);
        var attempt = new CacheWireClient(channel).GetValueAsync(ReadRequest(Present), cancellationToken: token);
        using (var connection = await listener.AcceptTcpClientAsync(token))
            connection.Close();

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(attempt, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(PublicBinaryChannel.IsExplicitRefusal(failure)).IsFalse();
        var unknown = new ServerCallException(FrameStatus.Unavailable, ServerOpContract.CommitOutcomeUnknownDetail);
        _ = await Assert.That(PublicBinaryChannel.IsExplicitRefusal(unknown)).IsFalse();
    }

    private static GetValueAsyncRequest ReadRequest(string key) => new() { CacheName = Cache, Key = key };
}
