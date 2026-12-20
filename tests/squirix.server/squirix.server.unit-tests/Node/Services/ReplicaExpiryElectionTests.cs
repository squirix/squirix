using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Exercises deadline decisions on leaders of successive terms with independent clocks and durable logs.</summary>
public sealed class ReplicaExpiryElectionTests : ServerUnitTestBase
{
    private const string Group = "n2";
    private const string Cache = "cache";
    private const string Key = "clock{election}";

    /// <summary>The next leader preserves an expired miss, or observes the original deadline while both clocks still precede it.</summary>
    /// <param name="offset">The new leader's offset in seconds. The ten-second bound belongs to this schedule only.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(-10)]
    [Arguments(10)]
    public async Task ElectedLeaderKeepsExpiryOrder(int offset, CancellationToken token)
    {
        using var first = new TempDirectory("expiry-first");
        using var second = new TempDirectory("expiry-successor");
        var reference = new FakeTimeProvider(ReplicaExpiryKit.Start);
        var deadline = reference.GetUtcNow() + ReplicaExpiryKit.Ttl;
        await using var original = await QuorumReadTestKit.OpenAsync(first, TimeProvider.System, token);
        await using var successor = await QuorumReadTestKit.OpenAsync(second, TimeProvider.System, token);
        var (former, _) = Create(original, "n1", reference);
        await using var leader = former;
        await PromoteAsync(leader, 2, token);
        var value = new NodeCacheEntry<StoredValue>(StoredValue.FromText("old"), 1, null, ReplicaExpiryKit.Ttl);
        await leader.CommitSetAsync(NewOperationId(), Cache, Key, value, token);
        var anchor = leader.Applier.AppliedIndex;
        var expired = offset < 0;
        reference.Advance(expired ? ReplicaExpiryKit.Ttl : ReplicaExpiryKit.Ttl - TimeSpan.FromSeconds(11));
        await leader.ConfirmReadAsync(token);
        var observed = await leader.ExpireAsync(Cache, Key, token);
        _ = await Assert.That(StoredValueProbe.Text(observed?.Value)).IsEqualTo(expired ? null : "old");
        var committed = leader.Applier.AppliedIndex;
        _ = await Assert.That(committed > anchor).IsEqualTo(expired);
        var replicaClock = new FakeTimeProvider(reference.GetUtcNow().AddSeconds(offset));
        var (replacement, physical) = Create(successor, "n3", replicaClock);
        await using var elected = replacement;
        await ReplicateAsync(leader, elected, anchor, committed, token);
        var previous = physical.RawReader.GetEntryRaw(new CacheKey(Cache, Key), token);
        _ = await Assert.That(previous?.ExpiresUtc).IsEqualTo(deadline.UtcDateTime);
        original.StateFor(Group).BecomeFollower(3, false);
        _ = await Assert.That(await leader.RetireAsync(token)).IsTrue();
        await PromoteAsync(elected, 3, token);
        await elected.ConfirmReadAsync(token);
        _ = await Assert.That(elected.Applier.AppliedIndex).IsGreaterThan(committed);
        var recovered = await elected.ExpireAsync(Cache, Key, token);
        _ = await Assert.That(StoredValueProbe.Text(recovered?.Value)).IsEqualTo(expired ? null : "old");
        if (expired)
            await RecreateAsync(elected, token);
        else
            _ = await Assert.That(recovered?.ExpiresUtc).IsEqualTo(deadline.UtcDateTime);
    }

    private static (ReplicaGroupCommitter Leader, ICacheOwner<StoredValue> Physical) Create(
        ReplicaGroupRegistry registry, string node, FakeTimeProvider clock)
    {
        var physical = new AcorinCacheAdapter<StoredValue>(new NodeCache<SlotValue>(clock, null, expiry: DeadlineAuthority.CommittedRecords), clock);
        var local = new RequestCacheAdapter<StoredValue>(physical);
        var leader = new ReplicaGroupCommitter(
            registry,
            OwnerRouters.Locator("n1", "n2", "n3"),
            new ScriptedGateway(),
            local,
            (Group, node),
            new ReplicaTopologyStamp(Fingerprint, 1),
            NullLogger<ReplicaGroupCommitter>.Instance)
        {
            Clock = clock,
            BudgetTimeProvider = TimeProvider.System,
            ShutdownTimeProvider = TimeProvider.System,
            Recovery = ReplicaCommitterDoubles.RecoveryLifecycle.Recovered(),
            Election = registry.StateFor(Group),
            Applier = new ReplicaGroupApplier(local, NullLogger.Instance, Group, node),
        };
        return (leader, physical);
    }

    private static async Task PromoteAsync(ReplicaGroupCommitter leader, ulong term, CancellationToken token)
    {
        _ = await Assert.That(leader.Registry.TryGetLog(Group, out var log)).IsTrue();
        _ = await log!.ObserveTermAsync(term, token);
        var state = leader.Registry.StateFor(Group);
        state.SetElectionDriven(true);
        _ = await Assert.That(await leader.PromoteAsync(term, token)).IsTrue();
        _ = await Assert.That(state.BecomeLeader(term)).IsTrue();
        _ = await Assert.That(state.GrantAuthority(term)).IsTrue();
    }

    private static async Task ReplicateAsync(
        ReplicaGroupCommitter leader, ReplicaGroupCommitter successor, ulong anchor, ulong committed, CancellationToken token)
    {
        _ = await Assert.That(leader.Registry.TryGetLog(Group, out var source)).IsTrue();
        _ = await Assert.That(successor.Registry.TryGetLog(Group, out var target)).IsTrue();
        var prefix = await source!.ReadEntriesAsync(1, int.CreateChecked(committed), token);
        _ = await Assert.That(prefix.CommitIndex).IsEqualTo(committed);
        FollowerLogEntry[] entries = [.. prefix.Entries];
        var append = new FollowerLogAppendRequest("n1", 2, 0, 0, committed, entries);
        _ = await Assert.That((await target!.AppendAsync(append, token)).Success).IsTrue();
        _ = await Assert.That((await target.AdvanceCommitAsync(committed, token)).Success).IsTrue();
        _ = await Assert.That((await target.GetStatusAsync(token)).CommitIndex).IsEqualTo(committed);
        await successor.Applier.CatchUpAsync(target, 0, anchor, token);
        _ = await Assert.That((await target.AdvanceAppliedAsync(anchor, token)).Success).IsTrue();
    }

    private static async Task RecreateAsync(ReplicaGroupCommitter leader, CancellationToken token)
    {
        await leader.CommitSetAsync(NewOperationId(), Cache, Key, Entry("fresh"), token);
        var index = leader.Applier.AppliedIndex;
        var delayed = await leader.ExpireAsync(Cache, Key, token);
        _ = await Assert.That(StoredValueProbe.Text(delayed?.Value)).IsEqualTo("fresh");
        _ = await Assert.That(leader.Applier.AppliedIndex).IsEqualTo(index);
    }
}
