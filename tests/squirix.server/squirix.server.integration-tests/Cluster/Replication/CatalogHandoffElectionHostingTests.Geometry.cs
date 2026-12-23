using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures;
using Squirix.Networking.Scurry;
using Squirix.RegisterTestKit;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Checks register continuity and fencing across both geometry transitions on live voters.</summary>
    /// <param name="replicas">Number of voting replicas.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(60_000)]
    public Task SplitAndMergeFenceRegisters(int replicas, CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: replicas, probe: VerifyGeometryAsync);

    private static async Task VerifyGeometryAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token)
    {
        var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
        var services = metadata.App.Services;
        var catalog = services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
        var parent = catalog.Current!.Ranges!.Routes.First();
        var source = await FindLeaderAsync(nodes, parent.Owner.ToString("N"), null, token);
        await WaitForCatalogAsync(source, catalog.Current.Revision, token);
        var boundary = (ulong)((parent.End + parent.Start) / 2);
        var left = parent with { Id = Guid.NewGuid(), End = boundary, Epoch = parent.Epoch + 1 };
        var right = parent with { Id = Guid.NewGuid(), Start = boundary, Epoch = parent.Epoch + 1 };
        var merged = parent with { Id = Guid.NewGuid(), Epoch = parent.Epoch + 2 };
        string[] keys = [KeyInRange(left, "geometry-left"), KeyInRange(right, "geometry-right")];
        var peers = ConnectParticipants(services).RangePeers(catalog, services.Require<ReplicaGroupCommitters>(), null);
        await using var writer = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(source.App), token);
        await using var reader = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(source.App), token);
        var output = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? control.StorageDirectory;
        _ = Directory.CreateDirectory(output);
        var prefix = Path.Join(output, $"geometry-rf{nodes.Length}");
        var history = await GeometryRegisters.RunAsync(source.Address, keys, prefix + ".history.json", async registers =>
        {
            await RoundAsync([parent], [left, right], "before-split", registers);
            await RoundAsync([left, right], [merged], "before-merge", registers);
        }, token);
        foreach (var key in keys)
        {
            _ = await Assert.That(await writer.SendAsync(token, "SET", key, "after-merge")).IsEqualTo("+OK");
            _ = await Assert.That(await reader.SendAsync(token, "GET", key)).IsEqualTo("after-merge");
        }

        var volumes = await control.StopVotersAsync();
        await RegisterEffects.VerifyAsync(prefix + ".effects.json", volumes, history, token);

        async Task RoundAsync(RangeRoute[] parents, RangeRoute[] successors, string value, GeometryRegisters registers)
        {
            foreach (var key in keys)
                _ = await Assert.That(await writer.SendAsync(token, "SET", key, value + key)).IsEqualTo("+OK");
            var oldHints = keys.Select(key => CursorWire.DirectHint(source, CursorWire.Cache, key, parents[0].Epoch)).ToArray();
            var state = catalog.Current!;
            var configuration = RangeDecisionLedger.Configuration(state, parent.Owner);
            var change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), configuration, configuration, [.. parents], [.. successors]);
            var command = new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.Range, null, null, null,
                Range: new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
            _ = await metadata.Committer.CommitCatalogAsync(command, token);
            await AdvanceAsync(false);
            await WaitForCatalogAsync(source, catalog.Current!.Revision, token);
            await CursorWire.VerifyRefusedAsync(source, parents[0].Epoch, keys, false, null, token);
            await CursorWire.VerifyRespRefusedAsync(source.App, keys, (null, source, parents[0].Epoch), token);
            var active = registers.Position;
            long releasing = 0;
            await registers.ExerciseFenceAsync(
                () =>
                {
                    releasing = registers.Position;
                    return AdvanceAsync(true);
                },
                token);
            var released = registers.Position;
            var published = catalog.Current!;
            await WaitForCatalogAsync(source, published.Revision, token);
            foreach (var route in successors)
                _ = await Assert.That(published.Ranges!.Routes.Contains(route)).IsTrue();
            foreach (var route in parents)
                _ = await Assert.That(published.Ranges!.Routes.Contains(route)).IsFalse();
            var result = published.Ranges!.Metadata.Decisions.Single(item => item.Change.SameAs(change));
            if (!(result.Reservation < result.Decision && result.Decision < result.Published && result.Published < result.Released &&
                result.Barrier is { } fence && result.Applied is { } applied && result.Cleanup is { } cleanup &&
                fence.Index < applied.Index && applied.Index < cleanup.Index))
                throw new InvalidDataException("Missing or unordered catalog and owner geometry evidence.");

            using var channel = CreateBinaryChannel(source.Address);
            for (var i = 0; i < keys.Length; i++)
            {
                var key = keys[i];
                var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
                await CursorWire.VerifyNativeRefusalAsync(channel, oldHints[i], BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, null, token);
                var set = CreateWrite(key);
                set.CacheName = CursorWire.Cache;
                await CursorWire.VerifyNativeRefusalAsync(channel, oldHints[i], BinaryOperation.SetEntry, set, SetAsyncResponse.Parser, null, token);
                _ = await Assert.That(await reader.SendAsync(token, "GET", key)).IsEqualTo(value + key);
            }

            await registers.VerifyAsync(token);
            var witness = new
            {
                active,
                releasing,
                completed = released,
                verified = registers.Position,
                operation = parents.Length == 1 ? "split" : "merge",
                replicas = nodes.Length,
                change.Attempt,
                parent.Owner,
                boundary,
                parents = parents.Select(route => route.Id),
                successors = successors.Select(route => route.Id),
                result.Reservation,
                result.Decision,
                result.Published,
                result.Released,
                fence,
                applied,
                cleanup,
                keys,
                values = keys.Select(key => value + key),
            };
            await File.WriteAllTextAsync(prefix + "." + witness.operation + ".json", JsonSerializer.Serialize(witness), token);
            await Console.Out.WriteLineAsync(("geometry-history " + JsonSerializer.Serialize(witness)).AsMemory(), token);

            async Task AdvanceAsync(bool release)
            {
                await catalog.WaitUntilValueAsync(
                    async (host, stopping) =>
                    {
                        var current = host.Current!;
                        var proof = current.Ranges!.Metadata.Decisions.Single(item => item.Change.SameAs(change));
                        if (proof.Aborted || (!release && proof.Published != 0))
                            throw new InvalidDataException("Geometry transition missed its committed fence.");
                        if (release ? proof.Released != 0 : proof.Decision != 0)
                            return true;
                        try
                        {
                            _ = await RangeGeometryDriver.AdvanceAsync(current, proof, peers, stopping);
                        }
                        catch (Exception error) when (CatalogHandoffWorker.Retryable(error))
                        {
                            // Re-read the catalog before retrying an ambiguous owner response.
                        }

                        return false;
                    },
                    TimeSpan.FromSeconds(10),
                    token);
            }
        }
    }
}
