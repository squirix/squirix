using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private static class RespRace
    {
        internal const string Before = "resp-before";
        internal const string FrozenBefore = "resp-frozen-before";
        internal const string FrozenAfter = "resp-frozen-after";
        internal const string Active = "resp-active";
        private const string Electing = "resp-electing";

        internal static async Task VerifyAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (Authority Source, Authority Target) pair,
            ServerApplication? stopped,
            string phase,
            CancellationToken token)
        {
            var source = pair.Source.App;
            var target = pair.Target.App;
            if (source == target)
            {
                if (string.Equals(phase, Active, StringComparison.Ordinal))
                    source = Alternative(hosts, stopped, target);
                else
                    target = Alternative(hosts, stopped, source);
            }

            var sourceUri = Endpoint(source);
            var targetUri = Endpoint(target);
            _ = await Assert.That(sourceUri).IsNotEqualTo(targetUri);
            await using var left = await RespSocketProbe.ConnectAsync(sourceUri, token);
            await using var right = await RespSocketProbe.ConnectAsync(targetUri, token);
            if (string.Equals(phase, FrozenBefore, StringComparison.Ordinal) || string.Equals(phase, FrozenAfter, StringComparison.Ordinal))
            {
                await VerifyFencedAsync(left, right, phase, token);
                return;
            }

            var active = string.Equals(phase, Active, StringComparison.Ordinal);
            var key = phase + DefaultTag;
            var owner = active ? right : left;
            var other = active ? left : right;
            var destination = active ? targetUri : sourceUri;
            var moved = string.Create(CultureInfo.InvariantCulture, $"-MOVED {RedisHashSlot.GetSlot(key)} {destination.Host}:{destination.Port}");
            await (Other: other, Key: key, Moved: moved).WaitUntilValueAsync(
                static async (state, stopping) => string.Equals(await state.Other.SendAsync(stopping, "GET", state.Key), state.Moved, StringComparison.Ordinal),
                token);
            var (sourceReply, targetReply) = await RaceAsync(left, right, key, token);
            _ = await Assert.That((sourceReply, targetReply)).IsEqualTo(active ? (moved, "+OK") : ("+OK", moved)).Because(phase);
            _ = await Assert.That(await owner.SendAsync(token, "GET", key)).IsEqualTo(active ? "target" : "source");
            _ = await Assert.That(await other.SendAsync(token, "GET", key)).IsEqualTo(moved);
            if (active)
                await VerifyTransferredAsync(owner, token);
        }

        internal static Task<RespSocketProbe> ConnectSurvivorAsync(
            (ServerApplication App, Uri Address)[] hosts, ServerApplication stopped, bool second, CancellationToken token)
        {
            var first = Alternative(hosts, stopped, null);
            return RespSocketProbe.ConnectAsync(Endpoint(second ? Alternative(hosts, stopped, first) : first), token);
        }

        internal static Task VerifyElectionAsync(RespSocketProbe source, RespSocketProbe target, CancellationToken token) =>
            VerifyFencedAsync(source, target, Electing, token);

        private static async Task VerifyFencedAsync(RespSocketProbe source, RespSocketProbe target, string phase, CancellationToken token)
        {
            var key = phase + DefaultTag;
            var (left, right) = await RaceAsync(source, target, key, token);
            var moved = string.Create(CultureInfo.InvariantCulture, $"-MOVED {RedisHashSlot.GetSlot(key)} ");
            if (string.Equals(phase, Electing, StringComparison.Ordinal))
                _ = await Assert.That(Refused(left, moved)).IsTrue().Because($"{phase} source returned {left}");
            else
                _ = await Assert.That(left).StartsWith("-TRYAGAIN ", StringComparison.Ordinal);

            _ = await Assert.That(Refused(right, moved)).IsTrue().Because($"{phase} target returned {right}");
        }

        private static bool Refused(string? reply, string moved) =>
            reply?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true || reply?.StartsWith(moved, StringComparison.Ordinal) == true;

        private static async Task<(string? Source, string? Target)> RaceAsync(
            RespSocketProbe source, RespSocketProbe target, string key, CancellationToken token)
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var left = SendAsync(source, false);
            var right = SendAsync(target, true);
            gate.SetResult();
            var replies = await Task.WhenAll(left, right);
            _ = await Assert.That(replies[1][0]).IsEqualTo("+OK");
            return (replies[0][0], replies[1][1]);

            async Task<string?[]> SendAsync(RespSocketProbe client, bool asking)
            {
                await gate.Task.WaitAsync(token);
                return await client.SendPipelineAsync(
                    asking ? [["ASKING"], ["SET", key, "target", "NX"]] : [["SET", key, "source", "NX"]],
                    token);
            }
        }

        private static async Task VerifyTransferredAsync(RespSocketProbe owner, CancellationToken token)
        {
            var values = await owner.SendPipelineAsync(
                [["GET", Before + DefaultTag], ["GET", FrozenBefore + DefaultTag], ["GET", Electing + DefaultTag], ["GET", FrozenAfter + DefaultTag]],
                token);
            _ = await Assert.That((values[0], values[1], values[2], values[3])).IsEqualTo(("source", "$-1", "$-1", "$-1"));
        }

        private static ServerApplication Alternative(
            (ServerApplication App, Uri Address)[] hosts, ServerApplication? stopped, ServerApplication? excluded)
        {
            foreach (var (app, _) in hosts)
            {
                if (app != stopped && app != excluded)
                    return app;
            }

            throw new InvalidOperationException("A separate live RESP endpoint is required for a competing create.");
        }

        private static Uri Endpoint(ServerApplication app) => app.Services.Require<NativeClientService>().RespUri!;
    }
}
