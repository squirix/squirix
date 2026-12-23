using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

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

        internal static async Task<string> VerifyAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (Authority Source, Authority Target) pair,
            ServerApplication? stopped,
            string phase,
            RangeRoute range,
            CancellationToken token,
            string? prior = null)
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
                await VerifyFencedAsync(left, right, phase, range, token);
                return string.Empty;
            }

            var key = KeyInRange(in range, phase);
            await Task.WhenAll(ReadyAsync(left), ReadyAsync(right));
            var replies = await RaceAsync(left, right, key, token);
            _ = await Assert.That(replies is ("+OK", "$-1") or ("$-1", "+OK")).IsTrue().Because($"{phase}: {replies}");
            var winner = string.Equals(replies.Source, "+OK", StringComparison.Ordinal) ? "source" : "target";
            _ = await Assert.That(await left.SendAsync(token, "GET", key)).IsEqualTo(winner);
            _ = await Assert.That(await right.SendAsync(token, "GET", key)).IsEqualTo(winner);
            if (string.Equals(phase, Active, StringComparison.Ordinal))
                await VerifyTransferredAsync(right, range, prior!, token);
            return winner;

            async Task ReadyAsync(RespSocketProbe client)
            {
                await client.WaitUntilValueAsync(
                    async (connection, stopping) =>
                    string.Equals(await connection.SendAsync(stopping, "GET", key), "$-1", StringComparison.Ordinal),
                    token);
            }
        }

        internal static Task<RespSocketProbe> ConnectSurvivorAsync(
            (ServerApplication App, Uri Address)[] hosts, ServerApplication stopped, bool second, CancellationToken token)
        {
            var first = Alternative(hosts, stopped, null);
            return RespSocketProbe.ConnectAsync(Endpoint(second ? Alternative(hosts, stopped, first) : first), token);
        }

        internal static Task VerifyElectionAsync(RespSocketProbe source, RespSocketProbe target, in RangeRoute range, CancellationToken token) =>
            VerifyFencedAsync(source, target, Electing, range, token);

        private static async Task VerifyFencedAsync(RespSocketProbe source, RespSocketProbe target, string phase, RangeRoute range, CancellationToken token)
        {
            var key = KeyInRange(in range, phase);
            var (left, right) = await RaceAsync(source, target, key, token);
            _ = await Assert.That(left).StartsWith("-TRYAGAIN ", StringComparison.Ordinal);
            _ = await Assert.That(right).StartsWith("-TRYAGAIN ", StringComparison.Ordinal);
        }

        private static async Task<(string? Source, string? Target)> RaceAsync(
            RespSocketProbe source, RespSocketProbe target, string key, CancellationToken token)
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var left = SendAsync(source, "source");
            var right = SendAsync(target, "target");
            gate.SetResult();
            var replies = await Task.WhenAll(left, right);
            return (replies[0], replies[1]);

            async Task<string?> SendAsync(RespSocketProbe client, string value)
            {
                await gate.Task.WaitAsync(token);
                return await client.SendAsync(token, "SET", key, value, "NX");
            }
        }

        private static async Task VerifyTransferredAsync(RespSocketProbe owner, RangeRoute range, string prior, CancellationToken token)
        {
            var values = await owner.SendPipelineAsync(
                [["GET", KeyInRange(in range, Before)], ["GET", KeyInRange(in range, FrozenBefore)], ["GET", KeyInRange(in range, Electing)], ["GET", KeyInRange(in range, FrozenAfter)]],
                token);
            _ = await Assert.That((values[0], values[1], values[2], values[3])).IsEqualTo((prior, "$-1", "$-1", "$-1"));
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
