using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Core;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Security;

/// <summary>Verifies the peer listener rejects compressed requests.</summary>
public sealed class PeerRequestCompressionTests : NodeIntegrationTestBase
{
    /// <summary>Compressed peer requests are refused before cache dispatch.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CompressedRequestIsRefused(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync("A", "B", cancellationToken: cancellationToken);
        var peer = cluster.Peers[0];
        var identity = cluster["B"].GetRequiredService<MtlsCertificate>();
        var tlsOptions = TestCertificates.CreatePeerTlsOptions([identity.NodeCertificate!], identity.TrustAnchor!, peer.NodeId);
        var client = new PeerSocketProbe(peer.InterNodeUri!, tlsOptions);
        var payload = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = "default",
            Key = "compressed-request",
            Entry = new NodeCacheEntry<object?> { Value = "compressed", Version = 1 }.MapToWire(),
        };
        await using var bytes = new MemoryStream();
        await using (var gzip = new GZipStream(bytes, CompressionLevel.Fastest, true))
            await gzip.WriteAsync(payload.ToByteArray(), cancellationToken);
        var ring = cluster["A"].GetRequiredService<RingFingerprint>().Value;
        var (status, _) = await client.SendRawAsync(
            PeerOperation.SetEntry,
            bytes.ToArray(),
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["squirix-ring-fingerprint"] = ring },
            -1,
            false,
            cancellationToken);
        _ = await Assert.That(status).IsEqualTo(FrameStatus.InvalidArgument);
        using var channel = CreateBinaryChannel(cluster["A"].Uri);
        var plain = new CacheWireClient(channel);
        var result = await plain.GetEntryAsync(new GetEntryAsyncRequest { CacheName = "default", Key = payload.Key }, cancellationToken: cancellationToken);
        _ = await Assert.That(result.Found).IsFalse();
    }
}
