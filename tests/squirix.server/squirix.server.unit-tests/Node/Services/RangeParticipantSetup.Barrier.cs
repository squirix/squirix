using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.UnitTests.Node.Services.RangeReplaySetup;

namespace Squirix.Server.UnitTests.Node.Services;

internal static partial class RangeParticipantSetup
{
    internal static async Task<(IFollowerLog Log, CatalogCheckpoint State)> StageValuesAsync(
        ReplicaGroupRegistry registry,
        RangeTransferPayload payload,
        CancellationToken token)
    {
        var bytes = await ExportValuesAsync(token);
        var chunk = new RangeTransferRecord(Identity, new HandoffLogPosition(2, 2), RangeTransferStep.Chunk, Cut, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
        var seal = new RangeTransferRecord(
            Identity,
            new HandoffLogPosition(3, 2),
            RangeTransferStep.Seal,
            Cut,
            1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
            Seal: new HandoffLogPosition(3, 2));
        var activate = seal with { Position = new HandoffLogPosition(4, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(8, 3) };
        var log = await OpenAsync(registry, Target, token);
        await SeedAsync(log, Target, token);
        var participant = new RangeParticipant(
            ClusterId,
            Target.GroupId,
            static () => Catalog(new RangeDecision(Change, 6)),
            payload,
            static (_, _) => throw new InvalidOperationException());
        _ = await participant.RestoreAsync(log, 1, token);
        foreach (var record in new[] { chunk, seal })
        {
            await AppendAsync(log, record, token);
            _ = await participant.ApplyAsync(record, token);
            _ = await Assert.That((await log.AdvanceAppliedAsync(record.Position.Index, token)).Success).IsTrue();
        }

        await AppendAsync(log, activate, token);
        return (log, Catalog(new RangeDecision(Change, 6, Cut, seal.Position, seal.Digest, 8, DecisionTerm: 3)) with { Groups = BarrierGroups() });
    }

    private static CatalogGroupDirectory BarrierGroups()
    {
        var membership = CatalogMembership.Bootstrap(RangeHostingManifest.Create(ClusterId, [Node("a"), Node("b"), Node("c")]), 1);
        return new CatalogGroupDirectory([], membership, 1).Declare(Source, membership, 2).Declare(Target, membership, 3);

        static CatalogNodeIdentity Node(string id)
        {
            return new CatalogNodeIdentity(
            id,
            Guid.NewGuid(),
            new Uri($"https://{id}:7001"),
            new Uri($"https://{id}:7002"),
            new Uri($"rediss://{id}:7003"));
        }
    }
}
