using System;
using System.Collections.Generic;
using System.Security.Claims;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Composition;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises delegated authentication, authorization and local admission through the recipient dispatcher.</summary>
public sealed class RespRangeRecipientTests
{
    private const string Connection = "resp:79";
    private const string Key = "one{shared}";
    private const string Operation = "018f643aa15d7000aadb13675d7b79cc";
    private const string Other = "two{shared}";
    private const string Retry = "-TRYAGAIN Range transfer or election in progress\r\n";
    private const string Subject = "delegated-user";

    private static readonly ClusterDirectHint Hint = new("00000000000000000000000000000003", 3, 5)
    {
        Range = new NativeRangeStamp(new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1), new Guid(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2), 2, Guid.Empty, RangePartitioner.Hash(Key)),
    };

    /// <summary>Each permission can independently veto SET XX before looking up an owner.</summary>
    /// <param name="denyUpdate">Whether update permission is denied.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ChecksBothConditionalWritePermissions(bool denyUpdate, CancellationToken token)
    {
        var peer = new Recipient { Denied = denyUpdate ? BinaryOperation.Update : BinaryOperation.SetEntry };
        await using var host = await peer.BuildAsync(token);
        var command = Frame(peer.Password, RespTestHost.Command("SET", Key, "new", "XX"));
        var result = await ExecuteAsync(host, command, token);
        _ = await Assert.That(result).IsEqualTo("-NOPERM cache operation denied\r\n");
        _ = await Assert.That(peer.Authorization.Count).IsEqualTo(denyUpdate ? 1 : 2);
        _ = await Assert.That(peer.Authorization[0].Path).IsEqualTo(CacheOperationPaths.Get(BinaryOperation.Update));
        if (!denyUpdate)
            _ = await Assert.That(peer.Authorization[1].Path).IsEqualTo(CacheOperationPaths.Get(BinaryOperation.SetEntry));
        foreach (var call in peer.Authorization)
        {
            _ = await Assert.That(call.Forwarded).IsTrue();
            _ = await Assert.That(call.ConnectionId).IsEqualTo(Connection);
            _ = await Assert.That(call.User?.FindFirst(ClaimTypes.NameIdentifier)?.Value).IsEqualTo(Subject);
        }

        _ = await Assert.That((peer.Lookups, peer.Forwards, peer.Executions.Count)).IsEqualTo((0, 0, 0));
    }

    /// <summary>Expired and canceled frames cannot start local work, including cancellation during resolution.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ChecksBudgetBeforeDispatch(CancellationToken token)
    {
        var peer = new Recipient();
        await using var host = await peer.BuildAsync(token);
        _ = await Assert.That(await ExecuteAsync(host, Frame(peer.Password, deadline: DateTime.UnixEpoch.Ticks), token)).IsEqualTo(Retry);
        using var canceled = new CancellationTokenSource();
        await canceled.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(
            ExecuteAsync(host, Frame(peer.Password), canceled.Token),
            TimeSpan.FromSeconds(2),
            TimeProvider.System,
            token);
        _ = await Assert.That((peer.Authorization.Count, peer.Lookups)).IsEqualTo((0, 0));

        using var abort = CancellationTokenSource.CreateLinkedTokenSource(token);
        peer.CancelOnLookup = abort;
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(
            ExecuteAsync(host, Frame(peer.Password), abort.Token),
            TimeSpan.FromSeconds(2),
            TimeProvider.System,
            token);
        _ = await Assert.That((peer.Lookups, peer.Forwards, peer.Executions.Count)).IsEqualTo((1, 0, 0));
    }

    /// <summary>A valid delegated atomic removal reaches local admission once with the caller and original operation intact.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task PreservesLocalCallerAndOperation(CancellationToken token)
    {
        var peer = new Recipient();
        await using var host = await peer.BuildAsync(token);
        var frame = Frame(peer.Password);
        var reply = await ExecuteAsync(host, frame, token);
        _ = await Assert.That(reply).IsEqualTo(":2\r\n");
        _ = await Assert.That((peer.Authorization.Count, peer.Lookups, peer.Forwards, peer.Executions.Count)).IsEqualTo((1, 1, 0, 1));
        var (request, context) = peer.Executions[0];
        _ = await Assert.That(request.CacheName).IsEqualTo("resp");
        _ = await Assert.That(request.OperationId).IsEqualTo(frame.OperationId);
        _ = await Assert.That(request.Keys.Count).IsEqualTo(2);
        _ = await Assert.That((request.Keys[0], request.Keys[1])).IsEqualTo((Key, Other));
        _ = await Assert.That(context).IsSameReferenceAs(peer.Authorization[0]);
        _ = await Assert.That(context.Path).IsEqualTo(CacheOperationPaths.Get(BinaryOperation.AtomicRemove));
        _ = await Assert.That(context is { Forwarded: true, ReportUnknownMutationOutcome: true }).IsTrue();
        _ = await Assert.That(context.ConnectionId).IsEqualTo(frame.ConnectionId);
        _ = await Assert.That(context.User?.FindFirst(ClaimTypes.NameIdentifier)?.Value).IsEqualTo(Subject);
        _ = await Assert.That(context.ClusterDirectHint).IsEqualTo(frame.Hint);
        _ = await Assert.That(context.RequiredLocalGroup).IsEqualTo(frame.Hint.GroupId);
    }

    /// <summary>Another destination, a newer leader or a changed partition proof ends this hop without re-forwarding.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RejectsChangedAuthorityWithoutRetry(CancellationToken token)
    {
        var peer = new Recipient();
        await using var host = await peer.BuildAsync(token);
        var original = Frame(peer.Password);
        var stamp = Hint.Range!;
        RespRangeRoute?[] stale =
        [
            null,
            new RespRangeRoute("new-leader", Hint),
            new RespRangeRoute(null, Hint with { Term = Hint.Term + 1 }),
            new RespRangeRoute(null, Hint with { Epoch = Hint.Epoch + 1 }),
            new RespRangeRoute(null, Hint with { Range = stamp with { Configuration = stamp.Configuration + 1 } }),
            new RespRangeRoute(null, Hint with { Range = stamp with { RangeId = Guid.AllBitsSet } }),
            new RespRangeRoute(null, Hint with { Range = stamp with { Hash = RangePartitioner.Hash(Other) } }),
        ];
        foreach (var route in stale)
        {
            peer.Route = route;
            _ = await Assert.That(await ExecuteAsync(host, original, token)).IsEqualTo(Retry);
        }

        _ = await Assert.That((peer.Lookups, peer.Forwards, peer.Executions.Count)).IsEqualTo((stale.Length, 0, 0));
    }

    /// <summary>A trusted peer hop cannot replace the original caller's credential or invent a mutation identity.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RejectsMissingOrInvalidDelegation(CancellationToken token)
    {
        var peer = new Recipient();
        await using var host = await peer.BuildAsync(token);
        const string noAuth = "-NOAUTH Authentication required.\r\n";
        _ = await Assert.That(await ExecuteAsync(host, Frame(null), token)).IsEqualTo(noAuth);
        _ = await Assert.That(await ExecuteAsync(host, Frame("invalid"), token)).IsEqualTo(noAuth);
        _ = await Assert.That(await ExecuteAsync(host, Frame(peer.Password, operationId: string.Empty), token)).IsEqualTo("-ERR syntax error\r\n");
        _ = await Assert.That((peer.Authorization.Count, peer.Lookups, peer.Forwards, peer.Executions.Count)).IsEqualTo((0, 0, 0, 0));
    }

    private static async Task<string> ExecuteAsync(ServerApplication host, RespForwardFrame frame, CancellationToken token)
    {
        var receiver = host.Services.Require<CacheCommands>();
        var incoming = RespForwardFrame.Parser.ParseFrom(frame.ToByteArray());
        var reply = await receiver.ExecuteForwardedAsync(incoming, token);
        return Encoding.UTF8.GetString(RespForwardReply.Parser.ParseFrom(reply.ToByteArray()).Payload);
    }

    private static RespForwardFrame Frame(string? credential, string? command = null, long? deadline = null, string operationId = Operation) => new()
    {
        Credential = credential,
        ConnectionId = Connection,
        OperationId = operationId,
        DeadlineUtcTicks = deadline ?? DateTime.UtcNow.AddSeconds(5).Ticks,
        Command = Encoding.UTF8.GetBytes(command ?? RespTestHost.Command("DEL", Key, Other)),
        Hint = Hint,
    };

    private sealed class Recipient : IRespRangeAuthority, IBinaryAuthorizationHook, IAtomicSlotRemove
    {
        internal List<CacheRequestContext> Authorization { get; } = [];

        internal CancellationTokenSource? CancelOnLookup { get; set; }

        internal BinaryOperation? Denied { get; init; }

        internal List<(AtomicRemoveRequest Request, CacheRequestContext Context)> Executions { get; } = [];

        internal int Forwards { get; private set; }

        internal int Lookups { get; private set; }

        internal string Password { get; private set; } = string.Empty;

        internal RespRangeRoute? Route { get; set; } = new RespRangeRoute(null, Hint);

        public ValueTask<FrameStatus> AuthorizeAsync(CacheRequestContext request)
        {
            Authorization.Add(request);
            return ValueTask.FromResult(
                Denied is { } operation && string.Equals(request.Path, CacheOperationPaths.Get(operation), StringComparison.Ordinal)
                    ? FrameStatus.PermissionDenied
                    : FrameStatus.Ok);
        }

        public Task<RespForwardReply> ForwardAsync(string nodeId, RespForwardFrame frame, CancellationToken token)
        {
            Forwards++;
            throw new InvalidOperationException("A recipient cannot forward a second time.");
        }

        public ValueTask<AtomicRemoveResponse> RemoveAsync(AtomicRemoveRequest request, ICacheRequestContext call, CancellationToken token)
        {
            Executions.Add((request, call is CacheRequestContext context ? context : throw new InvalidCastException()));
            return ValueTask.FromResult(new AtomicRemoveResponse { Removed = 2 });
        }

        public async ValueTask<RespRangeRoute?> ResolveRangeAsync(string[] keys, CancellationToken token)
        {
            Lookups++;
            if (CancelOnLookup is { } pending)
                await pending.CancelAsync();
            return Route;
        }

        internal async Task<ServerApplication> BuildAsync(CancellationToken token)
        {
            var credentials = TestJwtHelper.CreateRandomCredentials();
            Password = TestJwtHelper.CreateBearerToken(credentials, Subject);
            var services = TestNodeBuilder.CreateServices(false);
            _ = await services.ConfigureNodeAsync(
                static options => options.Uri = new Uri("https://localhost:55802"),
                loadDiscoveredSettings: false,
                configureComposition: args => args.SecurityOptions = new SecurityOptions
                {
                    JwtSigningKey = credentials.Base64SigningKey,
                    JwtIssuer = credentials.Issuer,
                    JwtAudience = credentials.Audience,
                },
                cancellationToken: token);
            _ = services.AddSingleton<IRespRangeAuthority>(this).AddSingleton<IBinaryAuthorizationHook>(this).AddSingleton<IAtomicSlotRemove>(this);
            return services.BuildNode();
        }
    }
}
