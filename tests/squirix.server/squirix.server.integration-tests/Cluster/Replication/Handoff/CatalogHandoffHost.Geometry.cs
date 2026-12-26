using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.RegisterTestKit;
using Squirix.Server.Cluster.Dynamic;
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
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private sealed record GeometryRound(
        (ServerApplication App, Uri Address)[] Nodes,
        Authority Source,
        ReplicaNetworkFaults? Election,
        RespSocketProbe Writer,
        RespSocketProbe Reader,
        string[] Keys,
        int Replicas,
        string Prefix,
        Guid Owner,
        ulong Boundary)
    {
        internal static async Task<CatalogCheckpoint> AdvanceAsync(
            (ServerApplication App, Uri Address)[] nodes,
            CatalogCheckpoint before,
            RangeChange change,
            bool release,
            CancellationToken token)
        {
            CatalogCheckpoint? completed = null;
            await nodes.WaitUntilValueAsync(
                async (hosts, stopping) =>
                {
                    // A catalog election can replace the command endpoint while the owner fence is held.
                    if (CurrentLeader(hosts, before) is not { } leader)
                        return false;

                    var (current, peers) = leader;
                    var proof = current.Ranges!.Metadata.Decisions.Single(item => item.Change.SameAs(change));
                    if (proof.Aborted || (!release && proof.Published != 0))
                        throw new InvalidDataException("Geometry transition missed its committed fence.");
                    if (release ? proof.Released != 0 : proof.Decision != 0)
                    {
                        completed = current;
                        return true;
                    }

                    try
                    {
                        _ = await RangeGeometryDriver.AdvanceAsync(current, proof, peers, stopping);
                    }
                    catch (Exception error) when (CatalogHandoffWorker.Retryable(error))
                    {
                        // Resolve authority and the exact committed attempt again on the next pass.
                    }

                    return false;
                },
                TimeSpan.FromSeconds(10),
                token);
            return completed!;
        }

        internal static async Task VerifyGeometryAsync(
            (ServerApplication App, Uri Address)[] nodes,
            CursorHosts control,
            CancellationToken token,
            ReplicaNetworkFaults? election = null)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var services = metadata.App.Services;
            var catalog = services.Require<CatalogHostState>();
            await CatalogElectionDiagnostics.WaitForInitialRangesAsync(nodes, catalog, token);
            var parent = catalog.Current!.Ranges!.Routes[0];
            var source = await FindLeaderAsync(nodes, parent.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(source, catalog.Current.Revision, token);
            var boundary = (ulong)((parent.End + parent.Start) / 2);
            var left = parent with { Id = Guid.NewGuid(), End = boundary, Epoch = parent.Epoch + 1 };
            var right = parent with { Id = Guid.NewGuid(), Start = boundary, Epoch = parent.Epoch + 1 };
            var merged = parent with { Id = Guid.NewGuid(), Epoch = parent.Epoch + 2 };
            string[] keys = [KeyInRange(in left, "geometry-left"), KeyInRange(in right, "geometry-right")];
            await using var writer = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(source.App), token);
            await using var reader = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(source.App), token);
            var output = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? control.StorageDirectory;
            _ = Directory.CreateDirectory(output);
            var prefix = Path.Join(output, election == null ? $"geometry-rf{nodes.Length}" : "election-geometry");
            var round = new GeometryRound(nodes, source, election, writer, reader, keys, nodes.Length, prefix, parent.Owner, boundary);
            var history = await GeometryRegisters.RunAsync(
                source.Address,
                LoopbackHttp.CreateTlsOptions(),
                keys,
                prefix + ".history.json",
                async registers =>
                {
                    await round.RunAsync([parent], [left, right], "before-split", registers, token);
                    await round.RunAsync([left, right], [merged], "before-merge", registers, token);
                },
                token);
            string[] set = ["SET", string.Empty, "after-merge"];
            string[] get = ["GET", string.Empty];
            foreach (var key in keys)
            {
                set[1] = key;
                get[1] = key;
                _ = await Assert.That(await writer.SendAsync(token, set)).IsEqualTo("+OK");
                _ = await Assert.That(await reader.SendAsync(token, get)).IsEqualTo("after-merge");
            }

            var volumes = await control.StopVotersAsync();
            await RegisterEffects.VerifyAsync(prefix + ".effects.json", volumes, history, token);
        }

        internal async Task RunAsync(RangeRoute[] parents, RangeRoute[] successors, string value, GeometryRegisters registers, CancellationToken token)
        {
            string[] set = ["SET", string.Empty, string.Empty];
            foreach (var key in Keys)
            {
                set[1] = key;
                set[2] = value + key;
                _ = await Assert.That(await Writer.SendAsync(token, set)).IsEqualTo("+OK");
            }

            var oldHints = Array.ConvertAll(Keys, key => CursorWire.DirectHint(Source, CursorWire.Cache, key, parents[0].Epoch));
            var metadata = await FindLeaderAsync(Nodes, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(metadata, Source.App.Services.Require<CatalogHostState>().Current!.Revision, token);
            var state = metadata.App.Services.Require<CatalogHostState>().Current!;
            foreach (var parent in parents)
                _ = await Assert.That(state.Ranges!.Routes.Contains(parent)).IsTrue();
            var configuration = RangeDecisionLedger.Configuration(state, Owner);
            var change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), configuration, configuration, [.. parents], [.. successors]);
            var command = new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                state.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
            var reserved = await metadata.Committer.CommitCatalogAsync(command, token);
            var decided = await AdvanceAsync(Nodes, reserved, change, false, token);
            await WaitForCatalogAsync(Source, decided.Revision, token);
            await CursorWire.VerifyRefusedAsync(Source, parents[0].Epoch, Keys, false, null, token);
            await CursorWire.VerifyRespRefusedAsync(Source.App, Keys, (null, Source, parents[0].Epoch), token);
            if (Election != null && parents.Length == 2)
                await FullRestart.RangeRestart.ElectSuccessorAsync(Nodes, metadata, Election, token);

            var active = registers.Position;
            long releasing = 0;
            var published = decided;
            await registers.ExerciseFenceAsync(
                async () =>
                {
                    releasing = registers.Position;
                    published = await AdvanceAsync(Nodes, decided, change, true, token);
                },
                token);
            var released = registers.Position;
            await WaitForCatalogAsync(Source, published.Revision, token);
            await VerifyAsync(published, change, oldHints, value, registers, (active, releasing, released), token);
        }

        private static (CatalogCheckpoint Current, RangeHandoffDriver.Peers Peers)? CurrentLeader((ServerApplication App, Uri Address)[] hosts, CatalogCheckpoint before)
        {
            foreach (var (app, _) in hosts)
            {
                var services = app.Services;
                var committers = services.Require<ReplicaGroupCommitters>();
                if (committers.FindAuthorized(CatalogLogCommand.GroupId) is not { Tenure.Authorized: true })
                    continue;

                var catalog = services.Require<CatalogHostState>();
                if (catalog.Current is not { } current || current.Revision < before.Revision)
                    continue;
                return current.ClusterId == before.ClusterId
                    ? (current, ConnectParticipants(services).RangePeers(catalog, committers, null))
                    : throw new InvalidDataException("Unexpected cluster during geometry transition.");
            }

            return null;
        }

        private static Guid[] RouteIds(ReadOnlySpan<RangeRoute> routes)
        {
            var result = new Guid[routes.Length];
            for (var i = 0; i < routes.Length; i++)
                result[i] = routes[i].Id;
            return result;
        }

        private async Task VerifyAsync(
            CatalogCheckpoint published,
            RangeChange change,
            ClusterDirectHint[] oldHints,
            string value,
            GeometryRegisters registers,
            (long Active, long Releasing, long Released) times,
            CancellationToken token)
        {
            var (active, releasing, released) = times;
            var parents = change.Parents;
            foreach (var route in change.Successors)
                _ = await Assert.That(published.Ranges!.Routes.Contains(route)).IsTrue();
            foreach (var route in parents)
                _ = await Assert.That(published.Ranges!.Routes.Contains(route)).IsFalse();
            var result = published.Ranges!.Metadata.Decisions.Single(item => item.Change.SameAs(change));
            if (!(result.Reservation < result.Decision && result.Decision < result.Published && result.Published < result.Released &&
                  result is { Barrier: { } fence, Applied: { } applied, Cleanup: { } cleanup } && fence.Index < applied.Index && applied.Index < cleanup.Index))
                throw new InvalidDataException("Missing or unordered catalog and owner geometry evidence.");

            using var channel = CreateBinaryChannel(Source.Address);
            string[] read = ["GET", string.Empty];
            for (var i = 0; i < Keys.Length; i++)
            {
                var key = Keys[i];
                var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
                await CursorWire.VerifyNativeRefusalAsync(channel, oldHints[i], BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, null, token);
                var set = CreateWrite(key);
                set.CacheName = CursorWire.Cache;
                await CursorWire.VerifyNativeRefusalAsync(channel, oldHints[i], BinaryOperation.SetEntry, set, SetAsyncResponse.Parser, null, token);
                read[1] = key;
                _ = await Assert.That(await Reader.SendAsync(token, read)).IsEqualTo(value + key);
            }

            await registers.VerifyAsync(token);
            var witness = new GeometryEvidence(
                active,
                releasing,
                released,
                registers.Position,
                parents.Length == 1 ? "split" : "merge",
                Replicas,
                change.Attempt,
                Owner,
                Boundary,
                RouteIds(change.Parents.AsSpan()),
                RouteIds(change.Successors.AsSpan()),
                result.Reservation,
                result.Decision,
                result.Published,
                result.Released,
                fence,
                applied,
                cleanup,
                Keys,
                Array.ConvertAll(Keys, key => value + key));
            var json = JsonSerializer.Serialize(witness, EvidenceJsonContext.Default.GeometryEvidence);
            await File.WriteAllTextAsync(Prefix + "." + witness.Operation + ".json", json, token);
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(("geometry-history " + json).AsMemory(), token);
        }
    }
}
