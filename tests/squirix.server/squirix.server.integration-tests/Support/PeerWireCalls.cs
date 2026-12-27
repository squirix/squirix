using System;
using System.Collections.Generic;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Networking.Scurry;

namespace Squirix.Server.IntegrationTests.Support;

internal static class PeerWireCalls
{
    extension(HttpClient client)
    {
        internal Task<TryAddAsyncResponse> AddEntryIfAbsentAsync(
            TryAddEntryAsyncRequest request,
            Dictionary<string, string>? headers = null,
            CancellationToken cancellationToken = default) => SendAsync(client, "owner/TryAddEntry", request, TryAddAsyncResponse.Parser, headers, cancellationToken);

        internal Task<AppendReplicaEntriesResponse> AppendReplicaEntriesAsync(
            AppendReplicaEntriesRequest request,
            Dictionary<string, string>? headers = null,
            CancellationToken cancellationToken = default) => SendAsync(
            client,
            "replication/AppendReplicaEntries",
            request,
            AppendReplicaEntriesResponse.Parser,
            headers,
            cancellationToken);

        internal Task<GetEntryAsyncResponse>
            GetEntryAsync(GetEntryAsyncRequest request, Dictionary<string, string>? headers = null, CancellationToken cancellationToken = default) => SendAsync(
            client,
            "owner/GetEntry",
            request,
            GetEntryAsyncResponse.Parser,
            headers,
            cancellationToken);

        internal Task<GetExpirationAsyncResponse> GetExpirationAsync(
            GetExpirationAsyncRequest request,
            Dictionary<string, string>? headers = null,
            CancellationToken cancellationToken = default) => SendAsync(client, "owner/GetExpiration", request, GetExpirationAsyncResponse.Parser, headers, cancellationToken);

        internal Task<GetReplicaStatusResponse> GetReplicaStatusAsync(
            GetReplicaStatusRequest request,
            Dictionary<string, string>? headers = null,
            CancellationToken cancellationToken = default) => SendAsync(
            client,
            "replication/GetReplicaStatus",
            request,
            GetReplicaStatusResponse.Parser,
            headers,
            cancellationToken);

        internal Task<GetValueAsyncResponse>
            GetValueAsync(GetValueAsyncRequest request, Dictionary<string, string>? headers = null, CancellationToken cancellationToken = default) => SendAsync(
            client,
            "owner/GetValue",
            request,
            GetValueAsyncResponse.Parser,
            headers,
            cancellationToken);

        internal Task<ReplicaVoteResponse> PreVoteAsync(ReplicaVoteRequest request, Dictionary<string, string>? headers = null, CancellationToken cancellationToken = default) =>
            SendAsync(client, "replication/PreVote", request, ReplicaVoteResponse.Parser, headers, cancellationToken);

        internal Task<ReplicaVoteResponse>
            RequestVoteAsync(ReplicaVoteRequest request, Dictionary<string, string>? headers = null, CancellationToken cancellationToken = default) => SendAsync(
            client,
            "replication/RequestVote",
            request,
            ReplicaVoteResponse.Parser,
            headers,
            cancellationToken);

        internal Task<SetAsyncResponse> SetEntryAsync(SetEntryAsyncRequest request, Dictionary<string, string>? headers = null, CancellationToken cancellationToken = default) =>
            SendAsync(client, "owner/SetEntry", request, SetAsyncResponse.Parser, headers, cancellationToken);
    }

    private static async Task<T> SendAsync<T>(
        HttpClient client,
        string path,
        WireMessage payload,
        WireParser<T> parser,
        Dictionary<string, string>? headers,
        CancellationToken cancellationToken)
        where T : WireMessage
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, PeerProtocol.Prefix + path)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(payload.ToByteArray()),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");
        if (headers != null)
        {
            foreach (var header in headers)
                request.Headers.Add(header.Key, header.Value);
        }

        using var response = await client.SendAsync(request, cancellationToken).ConfigureAwait(false);
        _ = response.EnsureSuccessStatusCode();
        var body = await response.Content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false);
        using var statuses = response.Headers.GetValues("squirix-status").GetEnumerator();
        if (!statuses.MoveNext())
            throw new InvalidOperationException("Missing peer status.");
        var code = int.Parse(statuses.Current, CultureInfo.InvariantCulture);
        return code == 0 ? parser.ParseFrom(body) : throw new ServerCallException(Unsafe.BitCast<int, FrameStatus>(code), BinaryCallError.Parser.ParseFrom(body));
    }
}
