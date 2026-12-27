using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeMutationSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantGrantTests
{
    /// <summary>AR27. A catalog tombstone revokes a previously restored disk before asynchronous local shutdown.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RetiredSourceRejectsServiceAndRestart(CancellationToken token)
    {
        using var root = new TempDirectory("retired-range-source");
        var state = Catalog(new RangeDecision(Change, 6));
        var mutation = Removal(2);
        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            var active = Create();
            var prefix = await active.RestoreAsync(log, 1, token);
            var applier = new ReplicaGroupApplier(new ReplicaOwnerTestKit.StubCache(), NullLogger.Instance, Source.StorageId)
            {
                RangeCluster = ClusterId,
                ReplicaGroup = Source.GroupId,
                RangeParticipant = active,
            };
            applier.ResetTo(1);
            applier.RecoverRangePrefix(ClusterId, 1, new HandoffLogPosition(1, 1), active.Capture(1).Span);
            _ = await Assert.That(applier.ServingRangePrefix!.Covers(ClusterId, 1, 1, 1, "cache", "gone")).IsTrue();
            _ = await Assert.That(active.PrepareMutation(in mutation).Length).IsGreaterThan(0);

            state = RetiredSource(CompletedSource());
            _ = await Assert.That(applier.ServingRangePrefix).IsNull();
            _ = await Assert.That(active.Capture(1).IsEmpty).IsTrue();
            _ = await Assert.That(active.CaptureForTransfer(1).IsEmpty).IsTrue();
            _ = NodeExceptionAssert.For<ServerCallException>().Throws((active, mutation), static input => input.active.PrepareMutation(in input.mutation));

            // An already committed record retains its historical meaning without granting live access.
            _ = await Assert.That(RangeMutationAuthority.Resolve(prefix!, state, mutation)!.Value.Route).IsEqualTo(Parent);
        }

        await using var reopened = Registry(root);
        var old = await OpenAsync(reopened, Source, token);
        _ = await Assert.That((await old.ReadRangeImageAsync(token))!.Owned[0]).IsEqualTo(Parent);
        var returning = Create();
        _ = await Assert.That(returning.RestoreAsync(old, 1, token).AsTask()).Throws<ReplicaUnseededException>();
        _ = await Assert.That(returning.Capture(1).IsEmpty).IsTrue();
        return;

        RangeParticipant Create()
        {
            return new RangeParticipant(
                ClusterId,
                Source.GroupId,
                () => state,
                UnusedPayload(),
                static (_, _) => throw new InvalidOperationException("Unexpected physical source cleanup."));
        }
    }

    /// <summary>AR27. Even a valid final checkpoint cannot be installed after the group exits the catalog.</summary>
    [Test]
    public async Task TombstoneRevokesCheckedSourceInstall()
    {
        var state = CompletedSource();
        var retired = Freeze with
        {
            Step = RangeTransferStep.Retire,
            Position = new HandoffLogPosition(3, 2),
            Seal = new HandoffLogPosition(3, 2),
            Decision = new HandoffLogPosition(8, 3),
            Publication = new HandoffLogPosition(9, 3),
        };
        var image = Image(Source) with { Applied = retired.Position, Owned = [], Grants = [], History = [Freeze.Encode(), retired.Encode()] };
        var install = new RangeInstall(image, () => state, UnusedPayload());
        _ = await Assert.That(install.IsCurrent()).IsTrue();
        state = RetiredSource(state);
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        _ = await Assert.That(new RangeInstall(image, () => state, UnusedPayload()).IsCurrent()).IsFalse();
    }

    private static CatalogCheckpoint CompletedSource() => Catalog(
        new RangeDecision(
            Change,
            6,
            Cut,
            new HandoffLogPosition(3, 2),
            ReplicaTargetStageDigest.Empty,
            8,
            Applied: new HandoffLogPosition(4, 2),
            Published: 9,
            Cleanup: new HandoffLogPosition(3, 2),
            Released: 10,
            DecisionTerm: 3,
            PublicationTerm: 3));

    private static CatalogCheckpoint RetiredSource(CatalogCheckpoint state)
    {
        var ranges = state.Ranges!;
        var proof = new RangeGroupLifecycleProof(ClusterId, Source.GroupId, 11, 1, 4, 2, 0, 0);
        var metadata = ranges.Metadata with { Lifecycle = [new RangeGroupLifecycle(Source.GroupId, 10, 11, 12, proof)] };
        return state with { Revision = 12, Ranges = ranges with { Metadata = metadata } };
    }
}
