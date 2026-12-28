using System;
using System.Buffers;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises the RESP ingress pipeline up to the encoded peer boundary without starting a listener.</summary>
public sealed partial class RespRangeIngressTests
{
    private const string Destination = "owner";
    private const string Key = "one{shared}界";
    private const string Other = "two{shared}界";
    private const string Retry = "-TRYAGAIN Range transfer or election in progress\r\n";
    private const string Unknown = "-ERR commit outcome unknown\r\n";
    private const string Value = "a\0b\r\n";

    /// <summary>The whole atomic set fits exactly once at the limit. An oversized frame cannot become another command.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task AtomicLimitIsEnforcedBeforeRouting(CancellationToken token)
    {
        await using var host = await CreateHostAsync(null, token);
        var authority = new Peer();
        authority.Replies.Enqueue(":32\r\n");
        var arguments = new string[34];
        arguments[0] = "DEL";
        for (var i = 1; i < arguments.Length; i++)
            arguments[i] = i.ToString(CultureInfo.InvariantCulture);

        var commands = RespTestHost.Command(arguments.AsSpan(0, 33)) + RespTestHost.Command(arguments) + RespTestHost.Command("PING");
        var result = await RunAsync(host, authority, commands, token);
        _ = await Assert.That(result).IsEqualTo(":32\r\n-ERR invalid RESP request framing\r\n");
        _ = await Assert.That(authority.Keys.Count).IsEqualTo(1);
        _ = await Assert.That(authority.Keys[0].AsSpan().SequenceEqual(arguments.AsSpan(1, 32))).IsTrue();
        _ = await Assert.That(authority.Frames.Count).IsEqualTo(1);
        _ = await Assert.That(WireReader.IsCompactId(authority.Frames[0].OperationId)).IsTrue();
    }

    /// <summary>Connection cancellation while resolving the authority stops before a peer sees a mutation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task EarlyCancellationStopsForwarding(CancellationToken token)
    {
        await using var host = await CreateHostAsync(null, token);
        using var abort = CancellationTokenSource.CreateLinkedTokenSource(token);
        var authority = new Peer { CancelAtResolution = abort };
        var canceled = false;
        try
        {
            _ = await RunAsync(host, authority, RespTestHost.Command("DEL", Key, Other), abort.Token);
        }
        catch (OperationCanceledException) when (abort.IsCancellationRequested)
        {
            canceled = true;
        }

        token.ThrowIfCancellationRequested();
        _ = await Assert.That(canceled).IsTrue();
        _ = await Assert.That(authority.Keys.Count).IsEqualTo(1);
        _ = await Assert.That(authority.Frames.Count).IsEqualTo(0);
    }

    /// <summary>Every supported data form has one authenticated hop and preserves its argument bytes and response position.</summary>
    /// <param name="protocol">The negotiated RESP version.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(2)]
    [Arguments(3)]
    public async Task ForwardsEachDataCommandOnce(int protocol, CancellationToken token)
    {
        var credentials = TestJwtHelper.CreateRandomCredentials();
        var password = TestJwtHelper.CreateBearerToken(credentials);
        await using var host = await CreateHostAsync(credentials, token);
        var authority = new Peer();
        var probes = new (string[] Arguments, string Reply, bool Write)[]
        {
            (["GET", Key], "$5\r\n" + Value + "\r\n", false),
            (["sEt", Other, Value, "PX", "17"], "+OK\r\n", true),
            (["SET", Key, Value, "nX", "EX", "8"], "+OK\r\n", true),
            (["SET", Key, Value, "PX", "7", "xx"], "+OK\r\n", true),
            (["SETNX", Key, Value], ":1\r\n", true),
            (["SETEX", Key, "4", Value], "+OK\r\n", true),
            (["PSETEX", Key, "5", Value], "+OK\r\n", true),
            (["DEL", Key], ":0\r\n", true),
            (["UNLINK", Other], ":1\r\n", true),
            (["DEL", Other, Key, Other], ":2\r\n", true),
            (["EXISTS", Key], ":1\r\n", false),
            (["TTL", Key], ":-1\r\n", false),
            (["PTTL", Key], ":-2\r\n", false),
            (["EXPIRE", Key, "4"], ":1\r\n", true),
            (["PEXPIRE", Key, "7"], ":0\r\n", true),
            (["EXPIRE", Key, "0"], ":0\r\n", true),
            (["PEXPIRE", Key, "-1"], ":1\r\n", true),
            (["PERSIST", Key], ":1\r\n", true),
        };

        var commands = new StringBuilder(RespTestHost.Command("GET", Key));
        _ = commands.Append(RespTestHost.Command("AUTH", "default", password));
        _ = commands.Append(RespTestHost.Command("HELLO", protocol.ToString(CultureInfo.InvariantCulture)));
        _ = commands.Append(RespTestHost.Command("ASKING"));
        var replies = new StringBuilder("-NOAUTH Authentication required.\r\n+OK\r\n");
        _ = replies.Append(protocol == 3 ? "%6\r\n" : "*12\r\n");
        _ = replies.Append("$6\r\nserver\r\n$7\r\nsquirix\r\n$7\r\nversion\r\n");
        _ = replies.Append(CultureInfo.InvariantCulture, $"${BuildMetadata.InformationalVersion.Length}\r\n{BuildMetadata.InformationalVersion}\r\n");
        _ = replies.Append(CultureInfo.InvariantCulture, $"$5\r\nproto\r\n:{protocol}\r\n$2\r\nid\r\n:1\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n$7\r\nmodules\r\n*0\r\n");
        _ = replies.Append("-ERR Redis Cluster discovery is unavailable for range routing\r\n");
        foreach (var (arguments, reply, _) in probes)
        {
            _ = commands.Append(RespTestHost.Command(arguments));
            authority.Replies.Enqueue(reply);
            _ = replies.Append(reply);
        }

        _ = commands.Append(RespTestHost.Command("PING"));
        _ = replies.Append("+PONG\r\n");
        var before = DateTime.UtcNow.Ticks;
        var result = await RunAsync(host, authority, commands.ToString(), token, true);
        _ = await Assert.That(result).IsEqualTo(replies.ToString());
        _ = await Assert.That(authority.Keys.Count).IsEqualTo(probes.Length);
        _ = await Assert.That(authority.Frames.Count).IsEqualTo(probes.Length);

        await AssertFramesAsync(authority, probes, password, before);
    }

    /// <summary>A rejected hop can be matched on both nodes without revealing the requested key.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ForwardRefusalIdentifiesBothHops(CancellationToken token)
    {
        await using var host = await CreateHostAsync(null, token);
        var sender = new EventRecordingLogger();
        var receiver = new EventRecordingLogger();
        var peer = new Peer();
        var ingress = new Peer
        {
            Recipient = new CacheCommands(host.Services.Require<CacheRequestDispatcher>(), null, TimeProvider.System, true, receiver, peer),
        };
        var result = await RunAsync(host, ingress, RespTestHost.Command("GET", Key), token, logger: sender);
        _ = await Assert.That(result).IsEqualTo(Retry);
        _ = await Assert.That(ingress.Frames.Count).IsEqualTo(1);
        _ = await Assert.That(peer.Frames.Count).IsEqualTo(0);
        var marker = string.Create(CultureInfo.InvariantCulture, $"deadlineTicks={ingress.Frames[0].DeadlineUtcTicks}");
        _ = await Assert.That(sender.Count(5014, marker)).IsEqualTo(1);
        _ = await Assert.That(receiver.Count(5014, marker)).IsEqualTo(1);
        _ = await Assert.That(sender.Count(5014, "reason=peer-reply")).IsEqualTo(1);
        _ = await Assert.That(sender.Count(5014, "destination=owner")).IsEqualTo(1);
        _ = await Assert.That(receiver.Count(5014, "reason=not-local")).IsEqualTo(1);
        _ = await Assert.That(receiver.Count(5014, "currentTerm=5")).IsEqualTo(1);
        _ = await Assert.That(sender.Count(5014, Key) + receiver.Count(5014, Key)).IsEqualTo(0);
    }

    /// <summary>A stale map is a refusal. A lost write reply is ambiguous and must not trigger another send.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LostMutationReplyPreservesPipeline(CancellationToken token)
    {
        await using var host = await CreateHostAsync(null, token);
        var authority = new Peer { RejectNextRoute = true, LoseNextReply = true };
        authority.Replies.Enqueue("$2\r\nok\r\n");
        var commands = RespTestHost.Command("SET", Other, Value) + RespTestHost.Command("SET", Key, Value) + RespTestHost.Command("GET", Other) + RespTestHost.Command("PING");
        var result = await RunAsync(host, authority, commands, token);
        _ = await Assert.That(result).IsEqualTo(Retry + Unknown + "$2\r\nok\r\n+PONG\r\n");
        _ = await Assert.That(authority.Keys.Count).IsEqualTo(3);
        _ = await Assert.That(authority.Frames.Count).IsEqualTo(2);
        _ = await Assert.That(authority.Frames[0].Hint).IsEqualTo(Peer.Hint(Key));
        _ = await Assert.That(WireReader.IsCompactId(authority.Frames[0].OperationId)).IsTrue();
        _ = await Assert.That(authority.Frames[1].Hint).IsEqualTo(Peer.Hint(Other));
    }

    /// <summary>Checks that lost read and unsent write refuse without replay.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task LostReadAndUnsentWriteDoNotReplay(CancellationToken token)
    {
        await using var host = await CreateHostAsync(null, token);
        var authority = new Peer { LoseNextReply = true };
        var get = RespTestHost.Command("GET", Key);
        _ = await Assert.That(await RunAsync(host, authority, get, token)).IsEqualTo(Retry);
        authority.NextFailure = new ServerCallException(FrameStatus.Unavailable, "Peer request failed.");
        _ = await Assert.That(await RunAsync(host, authority, get, token)).IsEqualTo(Retry);
        authority.NextFailure = new OperationCanceledException("Peer deadline elapsed.");
        _ = await Assert.That(await RunAsync(host, authority, get, token)).IsEqualTo(Retry);
        authority.NextFailure = new ServerCallException(
            FrameStatus.Unavailable,
            "Peer request failed.",
            new HttpRequestException(HttpRequestError.ConnectionError, "No peer connection."));
        _ = await Assert.That(await RunAsync(host, authority, RespTestHost.Command("SET", Key, Value), token)).IsEqualTo(Retry);
        _ = await Assert.That(authority.Frames.Count).IsEqualTo(4);
        _ = await Assert.That(authority.Frames[0].OperationId).IsEqualTo(string.Empty);
        _ = await Assert.That(authority.Frames[1].OperationId).IsEqualTo(string.Empty);
        _ = await Assert.That(authority.Frames[2].OperationId).IsEqualTo(string.Empty);
        _ = await Assert.That(WireReader.IsCompactId(authority.Frames[3].OperationId)).IsTrue();
    }

    private static async Task AssertFramesAsync(Peer authority, (string[] Arguments, string Reply, bool Write)[] probes, string password, long before)
    {
        var identities = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < probes.Length; i++)
        {
            var (arguments, _, write) = probes[i];
            var frame = authority.Frames[i];
            _ = await Assert.That(frame.Command.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(RespTestHost.Command(arguments)))).IsTrue();
            _ = await Assert.That(frame.ConnectionId).IsEqualTo("resp:1");
            _ = await Assert.That(string.Equals(frame.Credential, password, StringComparison.Ordinal)).IsTrue();
            _ = await Assert.That(frame.DeadlineUtcTicks > before).IsTrue();
            _ = await Assert.That(frame.Hint).IsEqualTo(Peer.Hint(arguments[1]));
            if (write)
                _ = await Assert.That(WireReader.IsCompactId(frame.OperationId) && identities.Add(frame.OperationId)).IsTrue();

            var keys = string.Equals(arguments[0], "DEL", StringComparison.Ordinal) ? arguments[1..] : [arguments[1]];
            _ = await Assert.That(authority.Keys[i].AsSpan().SequenceEqual(keys)).IsTrue();
        }

        _ = await Assert.That(authority.Frames[0].Hint.Range!.Hash).IsNotEqualTo(authority.Frames[1].Hint.Range!.Hash);
    }

    private static async Task<ServerApplication> CreateHostAsync(TestJwtCredentials? credentials, CancellationToken token, MeasuredOwner? owner = null)
    {
        var services = TestNodeBuilder.CreateServices(false);
        _ = await services.ConfigureNodeAsync(
            static options => options.Uri = new Uri("https://localhost:55801"),
            loadDiscoveredSettings: false,
            configureComposition: args => args.SecurityOptions = new SecurityOptions
            {
                JwtSigningKey = credentials?.Base64SigningKey,
                JwtIssuer = credentials?.Issuer,
                JwtAudience = credentials?.Audience,
            },
            cancellationToken: token);
        if (owner != null)
            _ = services.AddSingleton<IAtomicSlotRemove>(owner).AddSingleton<IRangeDemandMeter>(owner.Meter);
        return services.BuildNode();
    }

    private static async Task<string> RunAsync(
        ServerApplication host,
        Peer authority,
        string commands,
        CancellationToken token,
        bool authenticated = false,
        OwnerRouteMetrics? routes = null,
        IServerLogger? logger = null)
    {
        var services = host.Services;
        var validator = authenticated ? services.Require<NativeConnectionAuthenticationValidator>() : null;
        var cache = new CacheCommands(services.Require<CacheRequestDispatcher>(), validator, TimeProvider.System, true, logger ?? NullLogger.Instance, authority, routes);
        var session = new Session(validator, cache, 1, TimeProvider.System, authority, routes);
        await using var stream = new ReplyStream(Encoding.UTF8.GetBytes(commands));
        await session.RunAsync(stream, token, token);
        return stream.Text;
    }

    private sealed class Peer : IRespRangeAuthority, IClusterTopologyDiscovery
    {
        internal CancellationTokenSource? CancelAtResolution { get; init; }

        internal List<RespForwardFrame> Frames { get; } = [];

        internal List<string[]> Keys { get; } = [];

        internal bool Local { get; init; }

        internal bool LoseNextReply { get; set; }

        internal Exception? NextFailure { get; set; }

        internal CacheCommands? Recipient { get; init; }

        internal bool RejectNextRoute { get; set; }

        internal Queue<string> Replies { get; } = [];

        public Task<RespForwardReply> ForwardAsync(string nodeId, RespForwardFrame frame, CancellationToken token)
        {
            if (!string.Equals(nodeId, Destination, StringComparison.Ordinal))
                throw new InvalidOperationException("Unexpected RESP forwarding destination.");

            Frames.Add(RespForwardFrame.Parser.ParseFrom(frame.ToByteArray()));
            if (Recipient != null)
                return Recipient.ExecuteForwardedAsync(Frames[^1], token);
            if (NextFailure is { } failure)
            {
                NextFailure = null;
                throw failure;
            }

            if (LoseNextReply)
            {
                LoseNextReply = false;
                throw new IOException("Reply lost after submission.");
            }

            var reply = new RespForwardReply { Payload = Encoding.UTF8.GetBytes(Replies.Dequeue()) };
            return Task.FromResult(RespForwardReply.Parser.ParseFrom(reply.ToByteArray()));
        }

        public Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken) => throw new InvalidOperationException("RESP must not fetch a Redis topology.");

        public async ValueTask<RespRangeRoute?> ResolveRangeAsync(string[] keys, CancellationToken token)
        {
            Keys.Add(keys);
            if (CancelAtResolution is { } pending)
                await pending.CancelAsync();

            if (RejectNextRoute)
            {
                RejectNextRoute = false;
                return null;
            }

            return new RespRangeRoute(Local ? null : Destination, Hint(keys[0]));
        }

        internal static ClusterDirectHint Hint(string key) => new("00000000000000000000000000000003", 3, 5)
        {
            Range = new NativeRangeStamp(
                new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1),
                new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2),
                2,
                Guid.Empty,
                RangePartitioner.HashUtf8(Encoding.UTF8.GetBytes(key))),
        };
    }

    private sealed class ReplyStream : MemoryStream
    {
        private readonly ArrayBufferWriter<byte> _output = new();

        internal ReplyStream(byte[] requests)
            : base(requests, false)
        {
        }

        internal string Text => Encoding.UTF8.GetString(_output.WrittenSpan);

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            _output.Write(buffer.Span);
            return ValueTask.CompletedTask;
        }
    }
}
