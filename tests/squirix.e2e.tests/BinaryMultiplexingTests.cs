using System;
using System.Buffers.Binary;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Networking.Scurry;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests;

/// <summary>Covers reply pairing on a real SDK connection with an explicitly scheduled TLS peer.</summary>
public sealed class BinaryMultiplexingTests
{
    /// <summary>A late reply for a cancelled Get leaves the next replies intact on the same socket.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <exception cref="InvalidOperationException">The test listener did not bind an IP endpoint.</exception>
    [Test]
    public async Task CancelledGetKeepsConnectionUsable(CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(20));
        var token = timeout.Token;
        using var certificate = CreateTlsCertificate();
        var thumbprint = certificate.Thumbprint;
        var tlsOptions = new SslClientAuthenticationOptions
        {
            RemoteCertificateValidationCallback = (_, remote, _, _) => string.Equals(remote?.GetCertHashString(), thumbprint, StringComparison.Ordinal),
        };
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        if (listener.LocalEndpoint is not IPEndPoint endpoint)
            throw new InvalidOperationException("The TLS listener has no IP endpoint.");

        var uri = new UriBuilder(Uri.UriSchemeHttps, "localhost", endpoint.Port).Uri;
        var options = new SquirixClientOptions();
        options.Endpoints.Add(uri);

        var connecting = SquirixClient.ConnectAsync(options, tlsOptions, token);
        using var socket = await listener.AcceptTcpClientAsync(token);
        await using var stream = new SslStream(socket.GetStream());
        await NegotiateAsync(stream, certificate, token);

        await using var client = await connecting;
        var cache = await client.GetCacheAsync<string>("default", token);
        using var cancelled = CancellationTokenSource.CreateLinkedTokenSource(token);
        var first = cache.GetValueAsync("first", cancelled.Token);
        var (firstId, firstKey) = await ReadGetAsync(stream, token);
        _ = await Assert.That(firstKey).IsEqualTo("first");
        await cancelled.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(first, TimeSpan.FromSeconds(10), TimeProvider.System, token);

        var second = cache.GetValueAsync("second", token);
        var (secondId, secondKey) = await ReadGetAsync(stream, token);
        _ = await Assert.That(secondKey).IsEqualTo("second");
        _ = await Assert.That(secondId).IsNotEqualTo(firstId);
        await ReplyAsync(stream, secondId, "second value", token);
        _ = await Assert.That((await second).Value).IsEqualTo("second value");

        var third = cache.GetValueAsync("third", token);
        var (thirdId, thirdKey) = await ReadGetAsync(stream, token);
        _ = await Assert.That(thirdKey).IsEqualTo("third");
        _ = await Assert.That(thirdId).IsNotEqualTo(firstId);
        await ReplyAsync(stream, firstId, "late first value", token);
        await ReplyAsync(stream, thirdId, "third value", token);
        _ = await Assert.That((await third).Value).IsEqualTo("third value");
    }

    /// <summary>A mutation whose reply is lost on a single-copy connection is reported as ambiguous.</summary>
    /// <param name="closeConnection">Whether to close the connection or leave the request unanswered.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <exception cref="InvalidOperationException">The test listener did not bind an IP endpoint.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task UnconfirmedMutationDoesNotRetry(bool closeConnection, CancellationToken cancellationToken)
    {
        await WithPeerAsync(WriteAsync, cancellationToken);

        async Task WriteAsync(ISquirixClient client, TcpClient socket, SslStream stream, CancellationToken token)
        {
            var cache = await client.GetCacheAsync<string>("default", token);

            var write = cache.SetAsync("lost-reply", "written", cancellationToken: token);
            var header = GC.AllocateUninitializedArray<byte>(Frames.RequestBytes);
            await stream.ReadExactlyAsync(header, token);
            var (_, size, control) = Frames.ReadRequest(header);
            _ = await Assert.That(Frames.ReadOperationId(control)).IsEqualTo(Unsafe.BitCast<BinaryOperation, int>(BinaryOperation.SetEntry));
            var body = GC.AllocateUninitializedArray<byte>(size);
            await stream.ReadExactlyAsync(body, token);
            var request = (control & Frames.TracedRequest) == 0
                ? SetEntryAsyncRequest.Parser.ParseFrom(body)
                : SetEntryAsyncRequest.Parser.ParseFrom(BinaryTracedRequest.Parser.ParseFrom(body).Payload.Span);
            _ = await Assert.That(request.Key).IsEqualTo("lost-reply");
            if (closeConnection)
                socket.Close();

            _ = await NodeAsyncAssert.ThrowsAsync<CommitOutcomeUnknownException>(write, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        }
    }

    /// <summary>A lost administration reply preserves the generated identity without replaying the command.</summary>
    /// <param name="cancellationToken">Cancels the scheduled connection.</param>
    [Test]
    public Task LostRemovalReplyPreservesIdentity(CancellationToken cancellationToken)
    {
        return WithPeerAsync(
            static async (client, socket, stream, token) =>
            {
                var request = new Clustering.RemoveNodeRequest { ClusterId = Guid.NewGuid(), NodeId = "n3", Incarnation = Guid.NewGuid() };
                var pending = client.Cluster.RemoveNodeAsync(request, token);
                var header = GC.AllocateUninitializedArray<byte>(Frames.RequestBytes);
                await stream.ReadExactlyAsync(header, token);
                var (_, size, control) = Frames.ReadRequest(header);
                _ = await Assert.That(Frames.ReadOperationId(control)).IsEqualTo(Unsafe.BitCast<BinaryOperation, int>(BinaryOperation.ClusterCommand));
                var body = new byte[size];
                await stream.ReadExactlyAsync(body, token);
                socket.Close();
                var result = await pending;
                _ = await Assert.That(result.Code).IsEqualTo(Clustering.CommandCode.Unknown);
                _ = await Assert.That(result.OperationId).IsEqualTo(request.OperationId);
                _ = await Assert.That(result.Operation).IsNull();
            },
            cancellationToken);
    }

    /// <summary>A completed evaluation is not the completion of its placement.</summary>
    /// <param name="interrupt">Whether to lose confirmation on the first child read.</param>
    /// <param name="token">Cancels the scheduled peer.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public Task FollowsPlacementAfterEvaluation(bool interrupt, CancellationToken token) =>
        WithPeerAsync(
            async (client, stream, ct) =>
            {
                var cluster = client.Cluster;
                var id = Guid.NewGuid();
                var child = Guid.NewGuid();
                var request = new Clustering.RebalanceRequest { ClusterId = id, ExpectedCatalogRevision = 1, ExpectedPolicyRevision = 1 };
                var pending = cluster.RebalanceAsync(request, ct);
                var evaluation = Recorded(id, request.OperationId, "evaluation", Clustering.OperationKind.PlacementEvaluation);
                evaluation["PlacementOperationRef"] = "placement";
                var reply = new JsonObject { ["Operation"] = evaluation, ["Code"] = Unsafe.BitCast<Clustering.CommandCode, int>(Clustering.CommandCode.Completed) };
                _ = await ExchangeAsync(stream, Clustering.ClusterMethod.Rebalance, reply, ct);
                var placement = Recorded(id, child, "placement", Clustering.OperationKind.Placement);
                var completed = new JsonObject { ["IsConfirmed"] = true, ["Operation"] = placement };
                var missing = new JsonObject { ["Status"] = Unsafe.BitCast<Clustering.ReadStatus, int>(Clustering.ReadStatus.QuorumUnavailable) };
                var lookup = await ExchangeAsync(stream, Clustering.ClusterMethod.GetOperation, interrupt ? missing : completed, ct);
                _ = await Assert.That(lookup["OperationRef"]!.GetValue<string>()).IsEqualTo("placement");
                var result = await pending;
                _ = await Assert.That(result.RequestId).IsEqualTo(request.OperationId);
                _ = await Assert.That(result.OperationRef).IsEqualTo("placement");
                if (interrupt)
                {
                    _ = await Assert.That(result.Code).IsEqualTo(Clustering.CommandCode.Unknown);
                    _ = await Assert.That(result.Operation).IsNull();
                    var recovery = cluster.GetOperationAsync(result, ct);
                    var retry = await ExchangeAsync(stream, Clustering.ClusterMethod.GetOperation, completed, ct);
                    _ = await Assert.That(retry["OperationRef"]!.GetValue<string>()).IsEqualTo("placement");
                    _ = await Assert.That((await recovery).Operation!.OperationId).IsEqualTo(child);
                }
                else
                {
                    _ = await Assert.That(result.IsSuccess).IsTrue();
                    _ = await Assert.That(result.OperationId).IsEqualTo(child);
                }
            },
            token);

    /// <summary>Reconciliation selects the submitted identity without replaying the write.</summary>
    /// <param name="token">Cancels the scheduled peer.</param>
    [Test]
    public Task RecoversUnconfirmedRemoval(CancellationToken token) =>
        WithPeerAsync(
            static async (client, stream, ct) =>
            {
                var cluster = client.Cluster;
                var request = new Clustering.RemoveNodeRequest { ClusterId = Guid.NewGuid(), NodeId = "n3", Incarnation = Guid.NewGuid() };
                var pending = cluster.RemoveNodeAsync(request, ct);
                _ = await ExchangeAsync(stream, Clustering.ClusterMethod.RemoveNode, new JsonObject { ["Code"] = Unsafe.BitCast<Clustering.CommandCode, int>(Clustering.CommandCode.Unknown) }, ct);
                var recovery = cluster.GetOperationAsync(await pending, ct);
                var item = Recorded(request.ClusterId, request.OperationId, "removed", Clustering.OperationKind.NodeRemoval);
                var page = new JsonObject { ["IsConfirmed"] = true, ["Items"] = new JsonArray(item), ["ClusterId"] = request.ClusterId };
                var query = await ExchangeAsync(stream, Clustering.ClusterMethod.GetOperations, page, ct);
                _ = await Assert.That(query["ExpectedClusterId"]!.GetValue<Guid>()).IsEqualTo(request.ClusterId);
                _ = await Assert.That(query["OperationId"]!.GetValue<Guid>()).IsEqualTo(request.OperationId);
                _ = await Assert.That(query["OperationKind"]!.GetValue<int>()).IsEqualTo(Unsafe.BitCast<Clustering.OperationKind, int>(Clustering.OperationKind.NodeRemoval));
                _ = await Assert.That(query["Confirmed"]!.GetValue<bool>()).IsTrue();
                _ = await Assert.That((await recovery).Operation!.OperationRef).IsEqualTo("removed");
            },
            token);

    /// <summary>Paging preserves the pre-read event position even when a change arrives during the scan.</summary>
    /// <param name="confirmed">Whether to require a catalog barrier.</param>
    /// <param name="token">Cancels the scheduled peer.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public Task WatchesOversizedSnapshot(bool confirmed, CancellationToken token) =>
        WithPeerAsync(
            async (client, stream, ct) =>
            {
                var cluster = client.Cluster;
                var response = new JsonObject { ["Status"] = Unsafe.BitCast<Clustering.ReadStatus, int>(Clustering.ReadStatus.ProjectionTooLarge), ["CatalogRevision"] = 20, ["PageCursor"] = "start" };
                string? cursor;
                if (confirmed)
                {
                    var pending = cluster.GetConfirmedSnapshotAsync(cancellationToken: ct);
                    _ = await ExchangeAsync(stream, Clustering.ClusterMethod.GetConfirmedSnapshot, response, ct);
                    cursor = (await pending).EventCursor;
                }
                else
                {
                    var pending = cluster.GetSnapshotAsync(cancellationToken: ct);
                    _ = await ExchangeAsync(stream, Clustering.ClusterMethod.GetSnapshot, response, ct);
                    cursor = (await pending).EventCursor;
                }

                var scan = cluster.GetNodesAsync(new Clustering.PageQuery { ExpectedCatalogRevision = 20, Confirmed = confirmed }, ct);
                var page = new JsonObject { ["Items"] = new JsonArray(), ["CatalogRevision"] = 20, ["IsConfirmed"] = confirmed };
                _ = await ExchangeAsync(stream, Clustering.ClusterMethod.GetNodes, page, ct);
                _ = await Assert.That((await scan).IsSuccess).IsTrue();
                await using var events = cluster.WatchAsync(cursor!, ct).GetAsyncEnumerator(ct);
                var next = events.MoveNextAsync();
                var change = new JsonObject { ["ReportingNodeId"] = "n1", ["CatalogRevision"] = 21, ["Cursor"] = "next" };
                var position = await ExchangeAsync(stream, Clustering.ClusterMethod.Watch, change, ct);
                _ = await Assert.That(position.GetValue<string>()).IsEqualTo("start");
                _ = await Assert.That(await next).IsTrue();
                _ = await Assert.That(events.Current.CatalogRevision).IsEqualTo(21UL);
            },
            token);

    private static JsonObject Recorded(Guid cluster, Guid id, string reference, Clustering.OperationKind kind) => new()
    {
        ["ClusterId"] = cluster,
        ["OperationId"] = id,
        ["OperationRef"] = reference,
        ["Kind"] = Unsafe.BitCast<Clustering.OperationKind, int>(kind),
        ["Stage"] = "Completed",
        ["TerminalRevision"] = 3,
        ["CatalogRevision"] = 3,
        ["Status"] = Unsafe.BitCast<Clustering.OperationState, int>(Clustering.OperationState.Completed),
    };

    private static async Task<JsonNode> ExchangeAsync(SslStream stream, Clustering.ClusterMethod method, JsonObject result, CancellationToken token)
    {
        var header = GC.AllocateUninitializedArray<byte>(Frames.RequestBytes);
        await stream.ReadExactlyAsync(header, token);
        var (id, size, control) = Frames.ReadRequest(header);
        var body = new byte[size];
        await stream.ReadExactlyAsync(body, token);
        var request = (control & Frames.TracedRequest) == 0
            ? AdministrationRequest.Parser.ParseFrom(body)
            : AdministrationRequest.Parser.ParseFrom(BinaryTracedRequest.Parser.ParseFrom(body).Payload.Span);
        _ = await Assert.That(request.Method).IsEqualTo(Unsafe.BitCast<Clustering.ClusterMethod, uint>(method));
        var payload = JsonNode.Parse(request.Payload.Span) ?? new JsonObject();
        var reply = new AdministrationResponse { Version = 1, Payload = Encoding.UTF8.GetBytes(result.ToJsonString()) };
        var length = reply.CalculateSize();
        var frame = new byte[Frames.ReplyBytes + length];
        Frames.WriteReplyMessage(frame, id, length, 0, reply);
        await stream.WriteAsync(frame, token);
        return payload;
    }

    private static Task WithPeerAsync(Func<ISquirixClient, SslStream, CancellationToken, Task> exercise, CancellationToken token) =>
        WithPeerAsync((client, _, stream, ct) => exercise(client, stream, ct), token);

    private static async Task WithPeerAsync(Func<ISquirixClient, TcpClient, SslStream, CancellationToken, Task> exercise, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        var token = timeout.Token;
        using var certificate = CreateTlsCertificate();
        var thumbprint = certificate.Thumbprint;
        var tlsOptions = new SslClientAuthenticationOptions
        {
            RemoteCertificateValidationCallback = (_, remote, _, _) => string.Equals(remote?.GetCertHashString(), thumbprint, StringComparison.Ordinal),
        };
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        if (listener.LocalEndpoint is not IPEndPoint endpoint)
            throw new InvalidOperationException("The TLS listener has no IP endpoint.");

        var options = new SquirixClientOptions();
        options.Endpoints.Add(new UriBuilder(Uri.UriSchemeHttps, "localhost", endpoint.Port).Uri);
        var connecting = SquirixClient.ConnectAsync(options, tlsOptions, token);
        using var socket = await listener.AcceptTcpClientAsync(token);
        await using var stream = new SslStream(socket.GetStream());
        await NegotiateAsync(stream, certificate, token);
        await using var client = await connecting;
        await exercise(client, socket, stream, token);
        _ = await Assert.That(listener.Pending()).IsFalse();
    }

    private static X509Certificate2 CreateTlsCertificate()
    {
        using var authority = TestCertificates.CreateStandaloneCertificateAuthority();
        using var issued = TestCertificates.CreatePeerCertificate(authority, "localhost");
        return TestCertificates.LoadExportableCertificate(issued);
    }

    private static async Task NegotiateAsync(SslStream stream, X509Certificate2 certificate, CancellationToken cancellationToken)
    {
        await stream.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = certificate }, cancellationToken);
        var preface = GC.AllocateUninitializedArray<byte>(Frames.PrefaceBytes);
        await stream.ReadExactlyAsync(preface, cancellationToken);
        _ = await Assert.That(BinaryPrimitives.ReadUInt32BigEndian(preface)).IsEqualTo(Frames.Preface);
        preface[0] = Frames.Accepted;
        await stream.WriteAsync(preface.AsMemory(0, 1), cancellationToken);
    }

    private static async Task<(int Id, string Key)> ReadGetAsync(SslStream stream, CancellationToken cancellationToken)
    {
        var header = GC.AllocateUninitializedArray<byte>(Frames.RequestBytes);
        await stream.ReadExactlyAsync(header, cancellationToken);
        var (id, size, control) = Frames.ReadRequest(header);
        var operation = Unsafe.BitCast<int, BinaryOperation>((control & ~Frames.TracedRequest) >>> 16);
        _ = await Assert.That(operation).IsEqualTo(BinaryOperation.GetValue);
        var body = GC.AllocateUninitializedArray<byte>(size);
        await stream.ReadExactlyAsync(body, cancellationToken);
        var request = (control & Frames.TracedRequest) == 0
            ? GetValueAsyncRequest.Parser.ParseFrom(body)
            : GetValueAsyncRequest.Parser.ParseFrom(BinaryTracedRequest.Parser.ParseFrom(body).Payload.Span);
        return (id, request.Key);
    }

    private static Task ReplyAsync(SslStream stream, int id, string value, CancellationToken cancellationToken)
    {
        var reply = new GetValueAsyncResponse { Found = true, Value = new CacheValue { StringValue = value } };
        var size = reply.CalculateSize();
        var frame = GC.AllocateUninitializedArray<byte>(Frames.ReplyBytes + size);
        Frames.WriteReplyMessage(frame, id, size, 0, reply);
        return stream.WriteAsync(frame, cancellationToken).AsTask();
    }
}
