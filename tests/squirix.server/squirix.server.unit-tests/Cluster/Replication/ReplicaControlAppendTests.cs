using System;
using System.Collections.Concurrent;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Checks record families at the follower append boundary before durable term or log changes.</summary>
public sealed class ReplicaControlAppendTests
{
    private const string DataGroup = "n1";
    private static readonly Guid Cluster = new(27, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly byte[] Fingerprint = [9, 8, 7];

    /// <summary>The reserved dynamic group accepts cluster-bound catalog entries.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CatalogAcceptsLocalGenesis(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("replica-append-catalog");
        await using var registry = await StartAsync(directory, CatalogLogCommand.GroupId, true, cancellationToken);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());

        var result = await AppendAsync(follower, CatalogLogCommand.GroupId, Genesis(Cluster), cancellationToken);

        _ = await Assert.That((result.Success, result.LastLogIndex)).IsEqualTo((true, 1UL));
    }

    /// <summary>Repair sends durable membership entries only when the group uses the dynamic record format.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DynamicRepairSendsVotingRecord(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-catch-up-voting");
        await using var leader = await OpenLogAsync(Path.Join(dir, "leader"), cancellationToken);
        await using var follower = await OpenLogAsync(Path.Join(dir, "follower"), cancellationToken);
        var payload = Voting();
        var append = new FollowerLogAppendRequest("n1", 2, 0, 0, 0, new[] { new FollowerLogEntry(1, 2, payload) });
        _ = await Assert.That((await leader.AppendAsync(append, cancellationToken)).Success).IsTrue();
        _ = await leader.AdvanceCommitAsync(1, cancellationToken);
        var gateway = new FollowerLogRoutingGateway(new ConcurrentDictionary<string, FollowerLog>(StringComparer.Ordinal) { ["n2"] = follower });

        var legacy = await RepairAsync(leader, gateway, default, cancellationToken);
        _ = await Assert.That(legacy.Outcome).IsEqualTo(ReplicaCatchUpOutcome.Corrupt);
        _ = await Assert.That((await follower.GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(0UL);

        var repaired = await RepairAsync(leader, gateway, new ReplicaEntryPolicy(Cluster), cancellationToken);
        var resumed = await follower.GetStatusAsync(cancellationToken);
        _ = await Assert.That((repaired.Outcome, repaired.HeldThrough)).IsEqualTo((ReplicaCatchUpOutcome.CaughtUp, 1UL));
        _ = await Assert.That(resumed.VotingConfiguration!.Voting.NewVoters).IsEqualTo(0b0111UL);
    }

    /// <summary>A dynamic data group persists the valid voter record and exposes it as its effective configuration.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DynamicVotersBecomeEffective(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("replica-append-voters");
        await using var registry = await StartAsync(directory, DataGroup, true, cancellationToken);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());

        var result = await AppendAsync(follower, DataGroup, Voting(), cancellationToken);
        var status = (await follower.GetStatusAsync(DataGroup, cancellationToken))!.Value;

        _ = await Assert.That(result.Success).IsTrue();
        _ = await Assert.That(status.VotingConfiguration!.CanVote("n2")).IsTrue();
        _ = await Assert.That(status.VotingConfiguration.CanVote("n4")).IsFalse();
    }

    /// <summary>Unsupported, cross-group and misplaced records are refused without accepting a new leader term.</summary>
    /// <param name="fault">The invalid record or group combination.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <exception cref="InvalidOperationException">The requested fixture is unknown.</exception>
    [Test]
    [Arguments("static-voting")]
    [Arguments("static-catalog")]
    [Arguments("cross-group")]
    [Arguments("foreign-catalog")]
    [Arguments("cache-in-catalog")]
    [Arguments("misplaced-voting")]
    public async Task RefusedEntriesLeaveLogUntouched(string fault, CancellationToken cancellationToken)
    {
        var (group, dynamicPolicy, payload) = fault switch
        {
            "static-voting" => (DataGroup, false, Voting()),
            "static-catalog" => (CatalogLogCommand.GroupId, false, Genesis(Cluster)),
            "cross-group" => (DataGroup, true, Genesis(Cluster)),
            "foreign-catalog" => (CatalogLogCommand.GroupId, true, Genesis(Guid.Empty)),
            "cache-in-catalog" => (CatalogLogCommand.GroupId, true, CacheRecord()),
            "misplaced-voting" => (DataGroup, true, Voting(2)),
            _ => throw new InvalidOperationException("Unknown append fixture."),
        };

        using var directory = new TempDirectory("replica-append-refused");
        await using var registry = await StartAsync(directory, group, dynamicPolicy, cancellationToken);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());

        var before = (await follower.GetStatusAsync(group, cancellationToken))!.Value;
        var result = await AppendAsync(follower, group, payload, cancellationToken);
        var after = (await follower.GetStatusAsync(group, cancellationToken))!.Value;

        _ = await Assert.That(result.RefusalCode).IsEqualTo(RefusalCodes.ChecksumMismatch);
        _ = await Assert.That((after.CurrentTerm, after.LastLogIndex)).IsEqualTo((before.CurrentTerm, before.LastLogIndex));
    }

    /// <summary>A local replica removed by the catalog refuses a late append before the retained log changes term.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RetiredRecipientRefusesLateAppend(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("replica-append-retired");
        await using var registry = await StartAsync(directory, DataGroup, true, cancellationToken, true);
        var retired = false;
        var members = IReplicaMembership.Mock(MockBehavior.Strict);
        _ = members.IsMember(DataGroup, Arg.Any<string>()).Returns((_, node) => !retired || !string.Equals(node, "n1", StringComparison.Ordinal));
        var follower = new ReplicaFollower(registry, members.Object);
        var initial = await AppendAsync(follower, DataGroup, Voting(), cancellationToken);
        _ = await Assert.That(initial.Success).IsTrue();
        _ = await Assert.That(registry.TryGetLog(DataGroup, out var log)).IsTrue();

        retired = true;
        var late = new FollowerBatch([], "n2", 3, 1, 2, 0);
        var result = await follower.AppendAsync(DataGroup, Fingerprint, 1, late, cancellationToken);
        var after = await log!.GetStatusAsync(cancellationToken);
        _ = await Assert.That((result.Success, result.RefusalCode, after.CurrentTerm, after.LastLogIndex)).IsEqualTo((false, FollowerLogRefusal.NotMember, 2UL, 1UL));
    }

    private static Task<FollowerLogAppendResult> AppendAsync(ReplicaFollower follower, string groupId, byte[] payload, CancellationToken cancellationToken)
    {
        var batch = new FollowerBatch([new FollowerLogEntry(1, 2, payload)], "n1", 2, 0, 0, 0);
        return follower.AppendAsync(groupId, Fingerprint, 1, batch, cancellationToken);
    }

    private static byte[] CacheRecord()
    {
        var record = new ReplicaLogRecord(
            1,
            2,
            "op",
            "cache",
            new byte[] { 1 },
            "user-mutation",
            "cache",
            new byte[] { 1 },
            "set",
            new byte[] { 1 },
            ReadOnlyMemory<byte>.Empty,
            0,
            0,
            0);
        return ReplicaLogCodec.Encode(in record);
    }

    private static byte[] Genesis(Guid clusterId) => CatalogLogCodec.Encode(
        new CatalogLogCommand(CatalogLogCommand.CurrentVersion, clusterId, 1, 2, CatalogOperation.Genesis, new string('0', 64), null, null));

    private static async Task<FollowerLog> OpenLogAsync(string directory, CancellationToken cancellationToken)
    {
        var log = new FollowerLog(directory, DataGroup, GroupComposition.Create(DataGroup), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        try
        {
            await log.OpenSeededAsync(cancellationToken);
            return log;
        }
        catch
        {
            await log.DisposeAsync();
            throw;
        }
    }

    private static async Task<ReplicaCatchUpResult> RepairAsync(FollowerLog leader, IReplicaRpcGateway gateway, ReplicaEntryPolicy policy, CancellationToken cancellationToken)
    {
        var header = new ReplicaRpcHeader(DataGroup, Fingerprint, 1, 2, "n1", "n1");
        await using var sender = new ReplicaFollowerSender(gateway, "n2", in header, 1, 2, TimeSpan.FromSeconds(10)) { TimeProvider = TimeProvider.System };
        using var lease = await sender.BeginCatchUpAsync(cancellationToken);
        return await new ReplicaEntryCatchUpSession(leader, "n1", 2) { EntryPolicy = policy }.RunAsync(lease, cancellationToken);
    }

    private static async Task<ReplicaGroupRegistry> StartAsync(
        string directory,
        string groupId,
        bool dynamicPolicy,
        CancellationToken cancellationToken,
        bool explicitGenesis = false)
    {
        await SeededLogs.SeedGroupsAsync(directory, [groupId], cancellationToken);
        var registry = new ReplicaGroupRegistry(
            directory,
            [groupId],
            3,
            Fingerprint,
            1,
            NullLoggerFactory.Instance,
            new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, LocalNodeId = "n1" })
        {
            ElectionClock = TimeProvider.System,
            EntryPolicy = dynamicPolicy ? new ReplicaEntryPolicy(Cluster) : default,
            ExplicitMetadataGenesis = explicitGenesis,
        };
        try
        {
            await registry.OpenAsync(cancellationToken);
            return registry;
        }
        catch
        {
            await registry.DisposeAsync();
            throw;
        }
    }

    private static byte[] Voting(ulong index = 1)
    {
        var voters = new ReplicaVotingConfiguration(4, 0b0111, 0b0111);
        var record = new ReplicaVotingRecord(index, 2, ["n1", "n2", "n3", "n4"], in voters);
        var bytes = new byte[ReplicaVotingRecordCodec.Measure(record)];
        ReplicaVotingRecordCodec.Write(record, bytes);
        return bytes;
    }
}
