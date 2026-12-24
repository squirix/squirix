using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private static class QualificationGeometry
    {
        internal static async Task<CatalogCheckpoint> PrepareAsync(
            (ServerApplication App, Uri Address)[] hosts, CatalogCheckpoint prepared, bool merged, string evidenceFile, CancellationToken token)
        {
            var routes = prepared.Ranges!.Routes;
            if (routes.Length != 4 || routes[0].Owner != routes[1].Owner || routes[0].Owner != routes[2].Owner ||
                routes[0].Owner == routes[3].Owner || routes[0].Epoch != routes[1].Epoch || routes[0].End != routes[1].Start)
                throw new InvalidDataException("Expected adjacent equal-epoch ranges on the control owner and an independent destination.");

            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(metadata, prepared.Revision, token);
            var owner = await FindLeaderAsync(hosts, routes[0].Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(owner, prepared.Revision, token);
            await using var bytes = new MemoryStream();
            await using var writer = new Utf8JsonWriter(bytes);
            writer.WriteStartObject();
            writer.WriteString("cluster", prepared.ClusterId);
            writer.WriteNumber("replicas", hosts.Length);
            writer.WriteString("geometry", merged ? "merged" : "child");
            writer.WriteNumber("initialRevision", prepared.Revision);
            WriteRoutes(writer, "initial", routes.AsSpan());
            writer.WriteStartArray("transitions");
            var current = prepared;
            if (merged)
            {
                // Each new owner interval must have a distinct, committed merge in its ancestry.
                for (var i = 0; i < 2; i++)
                {
                    var parent = routes[i];
                    var middle = checked((ulong)((parent.Start + parent.End) / 2));
                    var children = Split(in parent, middle);
                    current = await ApplyAsync(metadata, current, [parent], children, writer, token);
                    current = await ApplyAsync(metadata, current, children, [Merge(in children[0], in children[1])], writer, token);
                }
            }
            else
            {
                var parent = Merge(routes[0], routes[1]);
                current = await ApplyAsync(metadata, current, [routes[0], routes[1]], [parent], writer, token);
                current = await ApplyAsync(metadata, current, [parent], Split(in parent, routes[1].Start), writer, token);
            }

            writer.WriteEndArray();
            var actual = current.Ranges!.Routes;
            VerifyRoutes(prepared, current);
            await WaitForCatalogAsync(owner, current.Revision, token);
            writer.WriteNumber("finalRevision", current.Revision);
            WriteRoutes(writer, "final", actual.AsSpan());
            writer.WriteEndObject();
            await writer.FlushAsync(token);
            using var output = File.OpenHandle(evidenceFile, FileMode.CreateNew, FileAccess.Write, FileShare.None, FileOptions.Asynchronous);
            await RandomAccess.WriteAsync(output, bytes.ToArray(), 0, token);
            return current;
        }

        private static void VerifyRoutes(CatalogCheckpoint prepared, CatalogCheckpoint current)
        {
            var routes = prepared.Ranges!.Routes;
            var actual = current.Ranges!.Routes;
            if (actual.Length != routes.Length || actual[2] != routes[2] || actual[3] != routes[3] || actual[0].Id == actual[1].Id)
                throw new InvalidDataException("The geometry changed the control routes or reused an identity.");
            for (var i = 0; i < 2; i++)
            {
                var expected = routes[i] with { Id = actual[i].Id, Epoch = checked(routes[i].Epoch + 2) };
                if (actual[i] != expected || actual[i].Id == routes[0].Id || actual[i].Id == routes[1].Id)
                    throw new InvalidDataException("The prepared interval lost its bounds, owner or lineage.");
            }
        }

        private static RangeRoute[] Split(in RangeRoute parent, ulong boundary) =>
        [
            parent with { Id = Guid.NewGuid(), End = boundary, Epoch = checked(parent.Epoch + 1) },
            parent with { Id = Guid.NewGuid(), Start = boundary, Epoch = checked(parent.Epoch + 1) },
        ];

        private static RangeRoute Merge(in RangeRoute left, in RangeRoute right) =>
            left with { Id = Guid.NewGuid(), End = right.End, Epoch = checked(Math.Max(left.Epoch, right.Epoch) + 1) };

        private static async Task<CatalogCheckpoint> ApplyAsync(
            Authority metadata, CatalogCheckpoint before, RangeRoute[] parents, RangeRoute[] successors, Utf8JsonWriter writer, CancellationToken token)
        {
            var services = metadata.App.Services;
            var catalog = services.Require<CatalogHostState>();
            var state = catalog.Current!;
            if (state.ClusterId != before.ClusterId || state.Revision < before.Revision ||
                !state.Ranges!.Routes.AsSpan().SequenceEqual(before.Ranges!.Routes.AsSpan()))
                throw new InvalidDataException("The prepared range map changed before reservation.");

            var configuration = RangeDecisionLedger.Configuration(state, parents[0].Owner);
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
            _ = await metadata.Committer.CommitCatalogAsync(command, token);
            var peers = ConnectParticipants(services).RangePeers(catalog, services.Require<ReplicaGroupCommitters>(), null);
            await GeometryRound.AdvanceAsync(catalog, peers, change, false, token);
            await GeometryRound.AdvanceAsync(catalog, peers, change, true, token);
            var published = catalog.Current!;
            var map = published.Ranges!;
            var proof = map.Metadata.Decisions.Single(item => item.Change.SameAs(change));
            var previous = state.Ranges.Routes;
            var index = previous.IndexOf(parents[0]);
            if (index < 0 || !previous.AsSpan(index, parents.Length).SequenceEqual(parents) ||
                !map.Routes.AsSpan().SequenceEqual(previous.RemoveRange(index, parents.Length).InsertRange(index, change.Successors).AsSpan()) ||
                map.Revision != proof.Published || state.Revision >= proof.Reservation || proof.Released > published.Revision)
                throw new InvalidDataException("The committed geometry did not replace exactly its parents.");

            WriteProof(writer, published.ClusterId, proof);
            return published;
        }

        private static void WriteProof(Utf8JsonWriter writer, Guid cluster, RangeDecision proof)
        {
            if (proof.Aborted || proof.Reservation >= proof.Decision || proof.Decision >= proof.Published || proof.Published >= proof.Released ||
                proof.DecisionTerm == 0 || proof.DecisionTerm > proof.PublicationTerm || proof.Barrier is not { } fence ||
                proof.Applied is not { } applied || proof.Cleanup is not { } cleanup || !applied.Follows(in fence) || !cleanup.Follows(in applied))
                throw new InvalidDataException("Missing or unordered catalog and owner geometry positions.");

            var change = proof.Change;
            var barrier = new RangeGeometryRecord(cluster, change, proof.Reservation, RangeGeometryStep.Fence, fence, fence);
            if (!string.Equals(barrier.FenceDigest(), proof.Digest, StringComparison.Ordinal))
                throw new InvalidDataException("Geometry digest does not bind the exact owner fence.");

            writer.WriteStartObject();
            writer.WriteString("operation", change.Parents.Length == 1 ? "split" : "merge");
            writer.WriteString("plan", change.Plan);
            writer.WriteString("attempt", change.Attempt);
            writer.WriteNumber("configuration", change.SourceConfiguration);
            WriteRoutes(writer, "parents", change.Parents.AsSpan());
            WriteRoutes(writer, "successors", change.Successors.AsSpan());
            writer.WriteNumber("reservation", proof.Reservation);
            writer.WriteNumber("decision", proof.Decision);
            writer.WriteNumber("decisionTerm", proof.DecisionTerm);
            writer.WriteNumber("published", proof.Published);
            writer.WriteNumber("publicationTerm", proof.PublicationTerm);
            writer.WriteNumber("released", proof.Released);
            writer.WriteString("digest", proof.Digest);
            WritePosition(writer, "fence", fence);
            WritePosition(writer, "applied", applied);
            WritePosition(writer, "cleanup", cleanup);
            writer.WriteEndObject();
        }

        private static void WritePosition(Utf8JsonWriter writer, string name, HandoffLogPosition position)
        {
            writer.WriteStartObject(name);
            writer.WriteNumber("index", position.Index);
            writer.WriteNumber("term", position.Term);
            writer.WriteEndObject();
        }

        private static void WriteRoutes(Utf8JsonWriter writer, string name, ReadOnlySpan<RangeRoute> routes)
        {
            writer.WriteStartArray(name);
            foreach (var route in routes)
            {
                writer.WriteStartObject();
                writer.WriteString("id", route.Id);
                writer.WriteNumber("start", route.Start);
                writer.WriteString("end", route.End.ToString(CultureInfo.InvariantCulture));
                writer.WriteString("owner", route.Owner);
                writer.WriteNumber("epoch", route.Epoch);
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
        }
    }
}
