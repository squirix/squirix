using System;
using System.Collections.Immutable;
using System.IO;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Runs committed catalog replay against a dedicated on-disk Raft log.</summary>
public sealed class CatalogLogReplayTests
{
    private static readonly Guid Cluster = Id(21);

    /// <summary>A metadata snapshot anchors replay of the committed suffix when no earlier projection survives.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task CompactedCatalogRestoresSuffix(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-snapshot-replay");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory);
        await using (var log = OpenLog(directory))
        {
            await log.OpenSeededAsync(token);
            await AppendAsync(log, Genesis(genesis, 1), 0, token);
            await AppendAsync(log, Admission(2, "d", 4), 1, token);
            _ = await log.AdvanceCommitAsync(2, token);
            await ReplayLog.CompactAsync(new CatalogReplicaState(store, genesis, log), log, 2, token);
            await AppendAsync(log, Admission(3, "e", 5), 2, token);
            await AppendAsync(log, Admission(4, "f", 6), 3, token);
            _ = await log.AdvanceCommitAsync(3, token);
            _ = await store.ReplayCommittedAsync(log, genesis, token);
        }

        File.Delete(Path.Join(directory, CatalogCheckpointStore.FirstName));
        File.Delete(Path.Join(directory, CatalogCheckpointStore.SecondName));
        await using var restarted = OpenLog(directory);
        await restarted.OpenAsync(token);
        var catalog = (await store.ReplayCommittedAsync(restarted, genesis, token))!;
        _ = await Assert.That(catalog.Revision).IsEqualTo(3UL);
        _ = await Assert.That(catalog.Membership!.Contains("d")).IsTrue();
        _ = await Assert.That(catalog.Membership.Contains("e")).IsTrue();
        _ = await Assert.That(catalog.Membership.Contains("f")).IsFalse();
        _ = await Assert.That((await restarted.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(3UL);
    }

    /// <summary>A new term and delayed abort cannot erase a committed geometry barrier or publish it prematurely.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DecisionSurvivesNewTermAndReplay(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range-replay");
        var manifest = RangeManifest(1);
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("a", manifest, token);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        var plan = RangeGroupAdmission.Initial(manifest)[0];
        var root = new RangeRoute(RangeGroupAllocation.InitialRangeId(Cluster, 0), 0, RangeBoundaryCodec.EndOfSpace, plan.GroupId, 1);
        var split = new RangeChange(Id(33), Id(34), 1, 1, [root], [root with { Id = Id(35), End = 100, Epoch = 2 }, root with { Id = Id(36), Start = 100, Epoch = 2 }]);
        var basis = new CatalogLogCommand(2, Cluster, 1, 1, CatalogOperation.Range, null, null, null);
        await using (var log = OpenLog(directory))
        {
            await ReplayLog.AppendSplitAsync(log, genesis, basis, (plan, root, split), token);
            var fence = await ReplayLog.AppendFenceAsync(log, basis, split, token);
            _ = await Assert.That(await store.ReplayCommittedAsync(log, genesis, token)).IsNull();
            _ = await log.AdvanceCommitAsync(5, token);
            var pending = await store.ReplayCommittedAsync(log, genesis, token);
            _ = await Assert.That(pending!.Ranges!.Metadata.Decisions[0].Decision).IsEqualTo(0UL);
            var forged = RangeDecisionLedger.Apply(pending, new RangeCatalogCommand(RangeCatalogAction.Commit, 5, split, fence.Position, Digest: new string('a', 64)), 6, 1);
            _ = await Assert.That(forged.Ranges!.Metadata.Decisions[0].Decision).IsEqualTo(0UL);
            _ = await log.AdvanceCommitAsync(6, token);
            await AppendAsync(log, basis with { Index = 7, Term = 2, Range = new RangeCatalogCommand(RangeCatalogAction.Abort, 6, split) }, 6, token);
            _ = await log.AdvanceCommitAsync(7, token);
        }

        await using var reopened = OpenLog(directory);
        await reopened.OpenAsync(token);
        var checkpoint = await store.ReplayCommittedAsync(reopened, genesis, token);
        var decision = checkpoint!.Ranges!.Metadata.Decisions[0];
        _ = await Assert.That(checkpoint.Revision).IsEqualTo(7UL);
        _ = await Assert.That(decision.Decision).IsEqualTo(6UL);
        _ = await Assert.That(decision.Aborted).IsFalse();
        _ = await Assert.That(decision.Released).IsEqualTo(0UL);
        _ = await Assert.That(checkpoint.Ranges.Routes[0]).IsEqualTo(root);
    }

    /// <summary>Checks that initial quota cannot grow when groups are added.</summary>
    /// <param name="limit">Limit applied to this scenario.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(1)]
    [Arguments(3)]
    [Arguments(101)]
    public async Task InitialQuotaCannotGrowWhenGroupsAreAdded(int limit, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range-quota");
        var manifest = RangeManifest(4) with { NamespaceCapacity = limit };
        var store = new CatalogGenesisStore(directory);
        var genesis = await store.AuthorizeAsync("a", manifest, token);
        var restored = (await store.ReadAsync(token))!;
        _ = await Assert.That(restored.Manifest.NamespaceCapacity).IsEqualTo(limit);
        var entry = new FollowerLogEntry(1, 1, CatalogLogCodec.Encode(Genesis(genesis, 1) with { Version = 2 }));
        var state = CatalogLogApply.Apply(null, restored, in entry, true);
        var quota = state.Ranges!.Metadata.NamespaceQuota!.Value;
        RangeGroupAdmission.RequireAgreement(manifest, state);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (manifest, state, limit),
            static item => RangeGroupAdmission.RequireAgreement(item.manifest with { NamespaceCapacity = item.limit + 1 }, item.state));

        var total = 0;
        foreach (var group in RangeGroupAdmission.Initial(manifest))
            total += quota.Initial(Cluster, group.GroupId);
        _ = await Assert.That(total).IsEqualTo(limit);
        _ = await Assert.That(quota.Initial(Cluster, Id(199))).IsEqualTo(0);
        _ = await Assert.That((manifest with { NamespaceCapacity = null }).Canonicalize().NamespaceCapacity).IsNull();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(manifest, static item => (item with { NamespaceCapacity = 0 }).Canonicalize());
    }

    /// <summary>Projects only the committed metadata voters through replay and a durable checkpoint round trip.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task MetadataRoutingUsesCommittedVoting(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-voting-replay");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory);
        await using var log = OpenLog(directory);
        await log.OpenSeededAsync(token);
        var stable = ReplicaVotingConfiguration.Stable(3);
        var jointVoting = new ReplicaVotingConfiguration(4, 0b0111, 0b1011);
        var finalVoting = new ReplicaVotingConfiguration(4, 0b1011, 0b1011);
        var joint = new ReplicaVotingRecord(4, 1, ["a", "b", "c", "d"], in jointVoting);
        var final = new ReplicaVotingRecord(5, 1, ["a", "b", "c", "d"], in finalVoting);
        await MetadataLog.AppendVotingAsync(log, new ReplicaVotingRecord(1, 1, ["a", "b", "c"], in stable), token);
        await AppendAsync(log, Genesis(genesis, 2), 1, token);
        await AppendAsync(log, Admission(3, "d", 4), 2, token);
        _ = await log.AdvanceCommitAsync(3, token);
        await MetadataLog.AppendVotingAsync(log, joint, token);

        var current = await store.ReplayCommittedAsync(log, genesis, token);
        var locator = new CatalogReplicaLocator(genesis.Manifest, () => current);
        _ = await Assert.That(locator.GetReplicaMembers(CatalogLogCommand.GroupId).AsSpan().SequenceEqual(["a", "b", "c"])).IsTrue();

        _ = await log.AdvanceCommitAsync(joint.Index, token);
        current = await store.ReplayCommittedAsync(log, genesis, token);
        _ = await Assert.That(MetadataLog.Matches(current!.MetadataVoting, joint)).IsTrue();
        _ = await Assert.That(locator.GetReplicaMembers(CatalogLogCommand.GroupId).AsSpan().SequenceEqual(["a", "b", "c", "d"])).IsTrue();
        await MetadataLog.AppendVotingAsync(log, final, token);
        current = await store.ReplayCommittedAsync(log, genesis, token);
        _ = await Assert.That(MetadataLog.Matches(current!.MetadataVoting, joint)).IsTrue();

        _ = await log.AdvanceCommitAsync(final.Index, token);
        current = await store.ReplayCommittedAsync(log, genesis, token);
        _ = await Assert.That(MetadataLog.Matches(current!.MetadataVoting, final)).IsTrue();
        current = await new CatalogCheckpointStore(directory).ReadAsync(token);
        _ = await Assert.That(MetadataLog.Matches(current!.MetadataVoting, final)).IsTrue();
        _ = await Assert.That(locator.GetReplicaMembers(CatalogLogCommand.GroupId).AsSpan().SequenceEqual(["a", "b", "d"])).IsTrue();
        _ = await Assert.That(locator.IsMember(CatalogLogCommand.GroupId, "c")).IsFalse();
        _ = await Assert.That(locator.IsMember(CatalogLogCommand.GroupId, "d")).IsTrue();
        current = await MetadataLog.RestoreMetadataAsync((store, genesis, directory), log, final.Index, token);
        _ = await Assert.That(MetadataLog.Matches(current!.MetadataVoting, final)).IsTrue();
    }

    /// <summary>A published catalog revision survives restart without flushing a second copy of its applied marker.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LiveCheckpointCarriesAppliedIndex(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-live-marker");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory);
        await using (var log = OpenLog(directory))
        {
            await log.OpenSeededAsync(token);
            var replica = new CatalogReplicaState(store, genesis, log);
            var first = Genesis(genesis, 1);
            await AppendAsync(log, first, 0, token);
            _ = await Assert.That((await log.AdvanceCommitAsync(1, token)).Success).IsTrue();
            await replica.ApplyAsync(1, CatalogLogCodec.Encode(first), token);
            var second = Admission(2, "d", 4);
            await AppendAsync(log, second, 1, token);
            _ = await Assert.That((await log.AdvanceCommitAsync(2, token)).Success).IsTrue();
            var flushes = log.Metadata.FlushCount;
            await replica.ApplyAsync(2, CatalogLogCodec.Encode(second), token);
            _ = await Assert.That(log.Metadata.FlushCount).IsEqualTo(flushes);
            _ = await Assert.That((await log.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(2UL);
            _ = await Assert.That((await store.ReadAsync(token))!.Revision).IsEqualTo(2UL);
        }

        await using (var restarted = OpenLog(directory))
        {
            await restarted.OpenAsync(token);
            var status = await restarted.GetStatusAsync(token);
            _ = await Assert.That((status.CommitIndex, status.LastAppliedIndex)).IsEqualTo((2UL, 1UL));
            var recovered = await store.ReplayCommittedAsync(restarted, genesis, token);
            _ = await Assert.That(recovered!.Membership!.Contains("d")).IsTrue();
            _ = await Assert.That((await restarted.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(2UL);
        }

        await using var reopened = OpenLog(directory);
        await reopened.OpenAsync(token);
        _ = await Assert.That((await reopened.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(2UL);
    }

    /// <summary>Recovery repairs the applied marker when the checkpoint was already published before interruption.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishedCheckpointRepairsApplyMarker(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-repair-applied");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory);
        await using (var log = OpenLog(directory))
        {
            await log.OpenSeededAsync(cancellationToken);
            await AppendAsync(log, Genesis(genesis, 1), 0, cancellationToken);
            _ = await log.AdvanceCommitAsync(1, cancellationToken);
            var membership = CatalogMembership.Bootstrap(genesis.Manifest, 1);
            await store.WriteAsync(new CatalogCheckpoint(Cluster, 1, membership), cancellationToken);
        }

        await using var restarted = OpenLog(directory);
        await restarted.OpenAsync(cancellationToken);
        _ = await Assert.That((await restarted.GetStatusAsync(cancellationToken)).LastAppliedIndex).IsEqualTo(0UL);

        var catalog = await store.ReplayCommittedAsync(restarted, genesis, cancellationToken);
        _ = await Assert.That(catalog!.Revision).IsEqualTo(1UL);
        _ = await Assert.That((await restarted.GetStatusAsync(cancellationToken)).LastAppliedIndex).IsEqualTo(1UL);
    }

    /// <summary>A retry after losing the reply and compacting the removal log observes the original retirement.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CompactionRetainsRemovalIdentity(CancellationToken token)
    {
        using var directory = new TempDirectory("removal-compaction");
        using var joining = new TempDirectory("removal-spare");
        var manifest = RangeManifest(4);
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("a", manifest, token);
        var plans = RangeGroupAdmission.Initial(manifest);
        var join = await new CatalogJoinStore(joining, true).PrepareAsync(Cluster, Node("d", 4) with { Incarnation = Guid.Empty }, token, manifest.DataReplicaCount);
        var request = new CatalogRemovalRequest(Cluster, Id(94), "d", join.Node.Incarnation);
        var edit = new RemoveNodeCommand(request, manifest);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        await using (var log = OpenLog(directory))
        {
            var basis = await ReplayLog.DeclareAsync(log, genesis, store, plans, token);
            _ = await ReplayLog.JoinAsync(log, genesis, store, join, basis, token);
            var initial = await ReplayLog.InitializeAsync(log, basis, plans, token);
            await AppendAsync(log, basis with { Index = 13, Operation = CatalogOperation.Range, Range = initial }, 12, token);
            _ = await log.AdvanceCommitAsync(13, token);
            var ready = await store.ReplayCommittedAsync(log, genesis, token);
            _ = await Assert.That(edit.Prepare(ready!, out var begin)).IsNull();
            await AppendAsync(log, begin! with { Index = 14, Term = 1 }, 13, token);
            _ = await log.AdvanceCommitAsync(14, token);
            var draining = await store.ReplayCommittedAsync(log, genesis, token);
            var finish = draining!.Ranges!.Metadata.Removal!.NextAssignment(draining)!;
            await AppendAsync(log, finish with { Index = 15, Term = 1 }, 14, token);
            _ = await log.AdvanceCommitAsync(15, token);
            await ReplayLog.CompactAsync(new CatalogReplicaState(store, genesis, log), log, 15, token);
        }

        File.Delete(Path.Join(directory, CatalogCheckpointStore.FirstName));
        File.Delete(Path.Join(directory, CatalogCheckpointStore.SecondName));
        await using var restarted = OpenLog(directory);
        await restarted.OpenAsync(token);
        var restored = await new CatalogCheckpointStore(directory, rangeFormat: true).ReplayCommittedAsync(restarted, genesis, token);
        var result = edit.Prepare(restored!, out var retry);
        _ = await Assert.That(retry).IsNull();
        _ = await Assert.That(result?.Outcome).IsEqualTo(CommandOutcome.Completed);
        _ = await Assert.That(result?.Operation?.AcceptedRevision).IsEqualTo(14UL);
        _ = await Assert.That(result?.Operation?.TerminalRevision).IsEqualTo(15UL);
        _ = await Assert.That(restored!.Membership!.Retirements.Length).IsEqualTo(1);
    }

    /// <summary>A join never implies group creation and a rejected layout leaves no genesis behind.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RangeProvisioningIsAdmissionIndependent(CancellationToken token)
    {
        using var directory = new TempDirectory("range-admission");
        var manifest = RangeManifest(4);
        var invalid = manifest with { InitialGroups = 65 };
        var identity = new CatalogGenesisStore(directory);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(identity.AuthorizeAsync("a", invalid, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(Directory.GetFileSystemEntries(directory)).IsEmpty();
        var genesis = await identity.AuthorizeAsync("a", manifest, token);
        var plans = RangeGroupAdmission.Initial(manifest);
        _ = await Assert.That(plans.Length).IsEqualTo(4);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        await using var log = OpenLog(directory);
        var command = await ReplayLog.DeclareAsync(log, genesis, store, plans, token);
        using var joining = new TempDirectory("range-new-host");
        var join = await new CatalogJoinStore(joining, true).PrepareAsync(Cluster, Node("d", 4) with { Incarnation = Guid.Empty }, token, manifest.DataReplicaCount);
        var extra = await ReplayLog.JoinAsync(log, genesis, store, join, command, token);
        var initial = await ReplayLog.InitializeAsync(log, command, plans, token);
        await AppendAsync(log, command with { Index = 13, Operation = CatalogOperation.Range, Range = initial }, 12, token);
        await AppendAsync(log, command with { Index = 14, Plan = extra }, 13, token);
        _ = await log.AdvanceCommitAsync(14, token);
        var grown = await store.ReplayCommittedAsync(log, genesis, token);
        _ = await Assert.That(grown!.Ranges!.Routes.Length).IsEqualTo(4);
        _ = await Assert.That(grown.Groups!.Placements.Length).IsEqualTo(5);
        _ = await Assert.That(grown.Membership!.Admissions.Length).IsEqualTo(4);
        _ = await Assert.That(grown.Groups.HasProof(extra.GroupId)).IsFalse();
        var learner = new CatalogLearnerPlan(Id(93), plans[0].GroupId, "d", "c");
        _ = await Assert.That(grown.Ranges.Metadata.Budget!.AllowsLearner(grown, learner)).IsFalse();
        await ReplayLog.VerifyEligibilityAsync(log, (directory, genesis, store), (join, command), grown, learner, token);
        var changed = manifest.PlacementBudget! with { GroupLimit = 200 };
        var foreign = genesis with { Manifest = manifest with { PlacementBudget = changed } };
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(store.ReplayCommittedAsync(log, foreign, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
    }

    /// <summary>A restart before genesis keeps the leader term but cannot invent an admission or map.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RangeRestartBeforeGenesis(CancellationToken token)
    {
        using var root = new TempDirectory("range-before-genesis");
        var genesis = await new CatalogGenesisStore(root).AuthorizeAsync("a", RangeManifest(1), token);
        var policy = new ReplicaEntryPolicy(Cluster, true, genesis.Manifest.DataReplicaCount);
        var factory = new ReplicaMutationFactory(new StubCache(), CatalogLogCommand.GroupId, 2, TimeProvider.System, NullLogger.Instance)
        {
            EntryPolicy = policy,
        };
        var entry = new FollowerLogEntry(1, 2, factory.PrepareLeaderTerm(1).CanonicalPayload);
        var state = CatalogLogApply.Apply(null, genesis, in entry, true);
        await new CatalogCheckpointStore(root, rangeFormat: true).WriteAsync(state, token);
        var restored = await new CatalogCheckpointStore(root, rangeFormat: true).ReadAsync(token);
        _ = await Assert.That(restored!.Revision).IsEqualTo(1UL);
        _ = await Assert.That(restored.Membership).IsNull();
        _ = await Assert.That(restored.Ranges!.Routes.IsEmpty).IsTrue();
        var preview = Genesis(genesis, 2) with { Term = 2 };
        var old = new FollowerLogEntry(2, 2, CatalogLogCodec.Encode(preview));
        _ = await Assert.That(policy.IsWellFormed(CatalogLogCommand.GroupId, in old)).IsFalse();
        var next = new FollowerLogEntry(2, 2, CatalogLogCodec.Encode(preview with { Version = CatalogLogCommand.RangeVersion }));
        _ = await Assert.That(policy.IsWellFormed(CatalogLogCommand.GroupId, in next)).IsTrue();
        var started = CatalogLogApply.Apply(restored, genesis, in next, true);
        _ = await Assert.That(started.Membership!.Admissions.Length).IsEqualTo(3);
    }

    /// <summary>Genesis remains unavailable until committed and a restart applies only the committed admission suffix.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplayAppliesOnlyCommittedSuffix(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-raft-replay");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory);
        await using (var log = OpenLog(directory))
        {
            await log.OpenSeededAsync(cancellationToken);
            await AppendAsync(log, Genesis(genesis, 1), 0, cancellationToken);
            _ = await Assert.That(await store.ReplayCommittedAsync(log, genesis, cancellationToken)).IsNull();

            _ = await log.AdvanceCommitAsync(1, cancellationToken);
            var seeded = await store.ReplayCommittedAsync(log, genesis, cancellationToken);
            _ = await Assert.That(seeded!.Membership!.Admissions.Length).IsEqualTo(3);
            _ = await Assert.That(seeded.Ranges).IsNull();

            await AppendAsync(log, Admission(2, "d", 4), 1, cancellationToken);
            _ = await log.AdvanceCommitAsync(2, cancellationToken);
            await AppendAsync(log, Admission(3, "e", 5), 2, cancellationToken);
        }

        await using var restarted = OpenLog(directory);
        await restarted.OpenAsync(cancellationToken);
        var catalog = await new CatalogCheckpointStore(directory).ReplayCommittedAsync(restarted, genesis, cancellationToken);
        var status = await restarted.GetStatusAsync(cancellationToken);

        _ = await Assert.That((status.CommitIndex, status.LastAppliedIndex, status.LastLogIndex)).IsEqualTo((2UL, 2UL, 3UL));
        _ = await Assert.That(catalog!.Membership!.Contains("d")).IsTrue();
        _ = await Assert.That(catalog.Membership.Contains("e")).IsFalse();
        _ = await Assert.That(catalog.Membership.Admissions.Length).IsEqualTo(4);
    }

    /// <summary>Replay fails closed when a committed genesis differs from the disk-bound manifest.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplayRefusesConflictingGenesis(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-conflicting-replay");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory);
        await using var log = OpenLog(directory);
        await log.OpenSeededAsync(cancellationToken);
        await AppendAsync(log, Genesis(genesis, 1) with { GenesisDigest = "another-genesis" }, 0, cancellationToken);
        _ = await log.AdvanceCommitAsync(1, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            store.ReplayCommittedAsync(log, genesis, cancellationToken),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(await store.ReadAsync(cancellationToken)).IsNull();
        _ = await Assert.That((await log.GetStatusAsync(cancellationToken)).LastAppliedIndex).IsEqualTo(0UL);
    }

    /// <summary>A conflicting committed join preserves the admitted identity and allows subsequent joins to apply.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplayRejectsConflictingJoinAndContinues(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-conflicting-join");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory);
        await using var log = OpenLog(directory);
        await log.OpenSeededAsync(cancellationToken);
        await AppendAsync(log, Genesis(genesis, 1), 0, cancellationToken);
        await AppendAsync(log, Admission(2, "d", 4), 1, cancellationToken);
        await AppendAsync(log, Admission(3, "d", 5), 2, cancellationToken);
        await AppendAsync(log, Admission(4, "e", 5), 3, cancellationToken);
        _ = await log.AdvanceCommitAsync(4, cancellationToken);

        var catalog = await store.ReplayCommittedAsync(log, genesis, cancellationToken);
        _ = await Assert.That(catalog!.Revision).IsEqualTo(4UL);
        _ = await Assert.That(catalog.Membership!.Admissions.Length).IsEqualTo(5);
        _ = await Assert.That(catalog.Membership.Admissions[3].Node.Incarnation).IsEqualTo(Id(4));
        _ = await Assert.That(catalog.Membership.Admissions[4].Node.NodeId).IsEqualTo("e");
        _ = await Assert.That((await log.GetStatusAsync(cancellationToken)).LastAppliedIndex).IsEqualTo(4UL);
    }

    private static CatalogLogCommand Admission(ulong index, string name, int node) => new(
        1,
        Cluster,
        index,
        1,
        CatalogOperation.Admit,
        null,
        new CatalogJoinRequest(Cluster, Id(100 + node), 1, Node(name, node)),
        name);

    private static async Task AppendAsync(FollowerLog log, CatalogLogCommand command, ulong commit, CancellationToken cancellationToken)
    {
        var entry = new FollowerLogEntry(command.Index, command.Term, CatalogLogCodec.Encode(command));
        var request = new FollowerLogAppendRequest("a", command.Term, command.Index - 1, command.Index == 1 ? 0UL : 1UL, commit, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, cancellationToken)).Success).IsTrue();
    }

    private static Task<CatalogGenesisFile> CreateGenesisAsync(string directory, CancellationToken cancellationToken)
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a", 1), Node("b", 2), Node("c", 3)]);
        return new CatalogGenesisStore(directory).AuthorizeAsync("a", manifest, cancellationToken);
    }

    private static CatalogLogCommand Genesis(CatalogGenesisFile genesis, ulong index) => new(1, Cluster, index, 1, CatalogOperation.Genesis, genesis.Digest, null, null);

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));

    private static FollowerLog OpenLog(string directory) => new(
        directory,
        CatalogLogCommand.GroupId,
        GroupComposition.Create(CatalogLogCommand.GroupId),
        NullLogger<FollowerLog>.Instance,
        TimeProvider.System);

    private static GenesisManifest RangeManifest(int count)
    {
        var hosts = new[] { Node("a", 1), Node("b", 2), Node("c", 3) };
        var budget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(hosts[0]), Host(hosts[1]), Host(hosts[2])]);
        return new GenesisManifest(2, Cluster, [.. hosts]) { InitialGroups = count, PlacementBudget = budget };

        static RangePlacementBudgetHost Host(CatalogNodeIdentity node)
        {
            return new RangePlacementBudgetHost(
                node.NodeId,
                node.Incarnation,
                node.NodeId,
                node.NodeId,
                true,
                64,
                32,
                new RangePlacementResources(100, 100, 100, 100, 100),
                default,
                new RangePlacementResources(1, 1, 1, 1, 1));
        }
    }

    private static class MetadataLog
    {
        internal static async Task AppendVotingAsync(FollowerLog log, ReplicaVotingRecord configuration, CancellationToken token)
        {
            var status = await log.GetStatusAsync(token);
            var entry = new FollowerLogEntry(configuration.Index, configuration.Term, ReplicaVotingRecordCodec.Encode(configuration));
            var request = new FollowerLogAppendRequest("a", configuration.Term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, new[] { entry });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        }

        internal static async Task CompactMetadataAsync(CatalogReplicaState replica, FollowerLog log, ulong index, CancellationToken token)
        {
            await replica.RecoverAsync(token);
            var (outcome, cut) = await log.CaptureCompactionAsync(index, token);
            _ = await Assert.That(outcome).IsEqualTo(GroupCompactionOutcome.Compacted);
            var capture = cut!.Value;
            var initial = capture.Snapshot;
            var complete = replica.AttachImage(in initial)!.Value;
            _ = await Assert.That(replica.ValidatesImage(in complete)).IsTrue();
            var current = replica.Current!;
            var conflicting = current with { MetadataVoting = current.MetadataVoting! with { Digest = new string('A', 64) } };
            var invalid = complete with { CatalogImage = CatalogCheckpointStore.Pack(conflicting) };
            _ = await Assert.That(replica.ValidatesImage(in invalid)).IsFalse();

            capture = capture with { Snapshot = complete };
            using var publication = (await log.PrepareCompactionAsync(capture, token))!;
            _ = await Assert.That(await log.CompactPreparedAsync(capture, publication, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        internal static bool Matches(CatalogMetadataVoting? actual, ReplicaVotingRecord expected) => actual is { } observed && observed.Index == expected.Index &&
                                                                                                     observed.Term == expected.Term && string.Equals(
                                                                                                         observed.Digest,
                                                                                                         Convert.ToHexString(
                                                                                                             SHA256.HashData(ReplicaVotingRecordCodec.Encode(expected))),
                                                                                                         StringComparison.Ordinal);

        internal static async Task<CatalogCheckpoint?> RestoreMetadataAsync(
            (CatalogCheckpointStore Store, CatalogGenesisFile Genesis, string Directory) files,
            FollowerLog log,
            ulong index,
            CancellationToken token)
        {
            await CompactMetadataAsync(new CatalogReplicaState(files.Store, files.Genesis, log), log, index, token);
            File.Delete(Path.Join(files.Directory, CatalogCheckpointStore.FirstName));
            File.Delete(Path.Join(files.Directory, CatalogCheckpointStore.SecondName));
            await log.DisposeAsync();
            await using var restarted = OpenLog(files.Directory);
            await restarted.OpenAsync(token);
            return await files.Store.ReplayCommittedAsync(restarted, files.Genesis, token);
        }
    }

    private static class ReplayLog
    {
        internal static async Task<RangeGeometryRecord> AppendFenceAsync(FollowerLog log, CatalogLogCommand basis, RangeChange split, CancellationToken token)
        {
            var fence = new RangeGeometryRecord(Cluster, split, 5, RangeGeometryStep.Fence, new HandoffLogPosition(4, 2), new HandoffLogPosition(4, 2));
            await AppendAsync(
                log,
                basis with
                {
                    Index = 6,
                    Range = new RangeCatalogCommand(RangeCatalogAction.Commit, 5, split, fence.Position, Digest: fence.FenceDigest()),
                },
                5,
                token);
            return fence;
        }

        internal static async Task AppendSplitAsync(
            FollowerLog log,
            CatalogGenesisFile genesis,
            CatalogLogCommand basis,
            (CatalogGroupPlan Plan, RangeRoute Root, RangeChange Split) proposal,
            CancellationToken token)
        {
            var (plan, root, split) = proposal;
            await log.OpenSeededAsync(token);
            await AppendAsync(log, Genesis(genesis, 1) with { Version = 2 }, 0, token);
            await AppendAsync(log, basis with { Index = 2, Operation = CatalogOperation.DeclareGroup, Plan = plan }, 1, token);
            await AppendAsync(
                log,
                basis with
                {
                    Index = 3,
                    Operation = CatalogOperation.GroupReady,
                    Proof = new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1),
                },
                2,
                token);
            await AppendAsync(
                log,
                basis with
                {
                    Index = 4,
                    Range = new RangeCatalogCommand(RangeCatalogAction.Initial, 3, Owners: [plan.GroupId], Ids: [root.Id]),
                },
                3,
                token);
            await AppendAsync(log, basis with { Index = 5, Range = new RangeCatalogCommand(RangeCatalogAction.Reserve, 4, split) }, 4, token);
        }

        internal static async Task CompactAsync(CatalogReplicaState replica, FollowerLog log, ulong index, CancellationToken token)
        {
            await replica.RecoverAsync(token);
            var (outcome, cut) = await log.CaptureCompactionAsync(index, token);
            _ = await Assert.That(outcome).IsEqualTo(GroupCompactionOutcome.Compacted);
            var capture = cut!.Value;
            var initial = capture.Snapshot;
            capture = capture with { Snapshot = replica.AttachImage(in initial)!.Value };
            using var publication = (await log.PrepareCompactionAsync(capture, token))!;
            _ = await Assert.That(await log.CompactPreparedAsync(capture, publication, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        internal static async Task<CatalogLogCommand> DeclareAsync(
            FollowerLog log,
            CatalogGenesisFile genesis,
            CatalogCheckpointStore store,
            ImmutableArray<CatalogGroupPlan> plans,
            CancellationToken token)
        {
            await log.OpenSeededAsync(token);
            await AppendAsync(log, Genesis(genesis, 1) with { Version = 2 }, 0, token);
            ulong index = 1;
            var command = new CatalogLogCommand(2, Cluster, 0, 1, CatalogOperation.DeclareGroup, null, null, null);
            foreach (var plan in plans)
            {
                index++;
                await AppendAsync(log, command with { Index = index, Plan = plan }, index - 1, token);
            }

            _ = await log.AdvanceCommitAsync(index, token);
            var before = await store.ReplayCommittedAsync(log, genesis, token);
            _ = await Assert.That(before!.Groups!.Placements.Length).IsEqualTo(4);
            _ = await Assert.That(before.Membership!.Admissions.Length).IsEqualTo(3);
            await AppendAsync(log, command with { Index = 6, Plan = plans[0] }, 5, token);
            return command;
        }

        internal static PlacementHost Enrollment(CatalogCheckpoint grown) => new(grown, "d")
        {
            HostId = "d",
            FailureDomain = "d",
            MaxReplicas = 64,
            MaxPreferredLeaders = 32,
            Capacity = new ResourceBudget(1L << 30, 2L << 30, TimeSpan.TicksPerSecond, 16L << 20, 10000),
            ReplicaDemand = new ResourceBudget(1L << 20, 1L << 20, 1000, 1024, 10),
            DiskWriteBytesPerSecond = 16L << 20,
            ReservedDiskWriteBytesPerSecond = 1L << 20,
            BaselineP99LatencyTicks = 600000,
            BaselineRequestsPerSecond = 10,
        };

        internal static async Task<RangeCatalogCommand> InitializeAsync(FollowerLog log, CatalogLogCommand command, ImmutableArray<CatalogGroupPlan> plans, CancellationToken token)
        {
            ulong index = 8;
            var owners = ImmutableArray.CreateBuilder<Guid>(plans.Length);
            var ids = ImmutableArray.CreateBuilder<Guid>(plans.Length);
            foreach (var plan in plans)
            {
                index++;
                var proof = new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1);
                await AppendAsync(log, command with { Index = index, Operation = CatalogOperation.GroupReady, Proof = proof }, index - 1, token);
                owners.Add(plan.GroupId);
                ids.Add(RangeGroupAllocation.InitialRangeId(Cluster, ids.Count));
            }

            return new RangeCatalogCommand(RangeCatalogAction.Initial, index, Owners: owners.MoveToImmutable(), Ids: ids.MoveToImmutable());
        }

        internal static async Task<CatalogGroupPlan> JoinAsync(
            FollowerLog log,
            CatalogGenesisFile genesis,
            CatalogCheckpointStore store,
            CatalogJoinRequest join,
            CatalogLogCommand command,
            CancellationToken token)
        {
            await AppendAsync(log, Admission(7, "d", 4) with { Version = 2, Join = join }, 6, token);
            _ = await log.AdvanceCommitAsync(7, token);
            var joined = await store.ReplayCommittedAsync(log, genesis, token);
            _ = await Assert.That(joined!.Membership!.Admissions.Length).IsEqualTo(4);
            _ = await Assert.That(joined.Groups!.Placements.Length).IsEqualTo(4);
            _ = await Assert.That(joined.Ranges!.Routes.IsEmpty).IsTrue();
            var extra = RangeGroupAllocation.CreateOnline(Cluster, Id(82), "a", ["a", "b", "c"]);
            await AppendAsync(log, command with { Index = 8, Plan = extra }, 7, token);
            _ = await log.AdvanceCommitAsync(8, token);
            var fenced = await store.ReplayCommittedAsync(log, genesis, token);
            _ = await Assert.That(fenced!.Groups!.Placements.Length).IsEqualTo(4);
            return extra;
        }

        internal static async Task VerifyEligibilityAsync(
            FollowerLog log,
            (string Directory, CatalogGenesisFile Genesis, CatalogCheckpointStore Store) files,
            (CatalogJoinRequest Join, CatalogLogCommand Command) admission,
            CatalogCheckpoint grown,
            CatalogLearnerPlan learner,
            CancellationToken token)
        {
            var (directory, genesis, store) = files;
            var (join, command) = admission;
            var edit = Enrollment(grown);
            _ = await Assert.That(edit.AdmissionId).IsEqualTo(join.OperationId);
            _ = await Assert.That(edit.Incarnation).IsEqualTo(join.Node.Incarnation);
            _ = await Assert.That(edit.IsEnrolled).IsFalse();
            var enroll = RangePlacementIntentTests.EnrollmentSetup.Prepare(edit, grown)!;
            var host = enroll.Host!;
            var stale = enroll with { Host = host with { Incarnation = Id(4) } };
            _ = await Assert.That(RangeDecisionLedger.Apply(grown, stale, 15, 1) == grown).IsTrue();
            await AppendAsync(log, command with { Index = 15, Operation = CatalogOperation.Range, Range = enroll }, 14, token);
            _ = await log.AdvanceCommitAsync(15, token);
            var eligible = await store.ReplayCommittedAsync(log, genesis, token);
            var reopened = await new CatalogCheckpointStore(directory, rangeFormat: true).ReplayCommittedAsync(log, genesis, token);
            _ = await Assert.That(reopened!.Ranges!.Metadata.Budget!.AllowsLearner(reopened, learner)).IsTrue();
            var enrolled = await VerifyEnrolledAsync(reopened, edit);
            _ = await Assert.That(PlacementHost.ConfirmedRevision(reopened, enroll)).IsEqualTo(15UL);
            _ = await Assert.That(RangePlacementIntentTests.EnrollmentSetup.Prepare(enrolled, reopened)).IsNull();
            _ = await Assert.That(RangePlacementIntentTests.EnrollmentSetup.Prepare(edit, reopened)).IsNull();
            _ = await Assert.That(reopened.Groups!.Placements.Length).IsEqualTo(grown.Groups!.Placements.Length);
            _ = await Assert.That(RangeDecisionLedger.Apply(eligible!, enroll with { ExpectedRevision = 15 }, 16, 1) == eligible).IsTrue();
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((eligible, grown), static item => item.eligible!.ValidateSuccessor(item.grown with { Revision = 16 }));
        }

        internal static async Task<PlacementHost> VerifyEnrolledAsync(CatalogCheckpoint reopened, PlacementHost edit)
        {
            var enrolled = new PlacementHost(reopened, "d");
            _ = await Assert.That(enrolled.IsEnrolled).IsTrue();
            _ = await Assert.That(enrolled.Incarnation).IsEqualTo(edit.Incarnation);
            _ = await Assert.That(enrolled.Capacity.NetworkBytesPerSecond).IsEqualTo(edit.Capacity.NetworkBytesPerSecond);
            _ = await Assert.That(enrolled.BaselineP99LatencyTicks).IsEqualTo(edit.BaselineP99LatencyTicks);
            _ = await Assert.That(enrolled.ReservedDiskWriteBytesPerSecond).IsEqualTo(edit.ReservedDiskWriteBytesPerSecond);
            return enrolled;
        }
    }
}
