using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks write and eviction agreement on healthy replicas.</summary>
public sealed class GroupLogAuditTests : GroupLogAuditFixture
{
    /// <summary>Writes committed through the leader, one of them retried, appear once each and identically on every member.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CommittedWritesPassTheAudit(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], Options("audit-writes"), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (leader, _) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);
        var key = cluster[leader].FindKeyOwnedBy(Scope, Group);
        var operations = new string[5];
        for (var i = 0; i < operations.Length; i++)
        {
            operations[i] = Guid.NewGuid().ToString("N");
            await CommitAsync(probe, cluster[leader], key, operations[i], cancellationToken);
        }

        await CommitAsync(probe, cluster[leader], key, operations[0], cancellationToken);
        var report = await GroupLogAudit.RunAsync(cluster, Group, Three, Bound, cancellationToken);

        _ = await Assert.That(report.ClientEntries).IsEqualTo(operations.Length);
        _ = await Assert.That(report.SharedFrom).IsLessThanOrEqualTo(report.SharedTo);
    }

    /// <summary>A committed pressure removal is applied to all three replicas.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task MemoryEvictionAgreesOnAllCopies(CancellationToken cancellationToken)
    {
        const int budget = 2048;
        var options = Options("memory-eviction", budget: budget);
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], options, cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (leader, _) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);
        var host = cluster[leader];
        var key = host.FindKeyOwnedBy(Scope, Group);
        var operation = Guid.NewGuid().ToString("N");
        await CommitAsync(probe, host, key, operation, cancellationToken, new string('x', budget));
        var stats = host.GetRequiredService<ICacheStats>();
        await probe.Ledger(Group).UntilValueAsync(stats, static (s, _) => ValueTask.FromResult(s.EntryCount == 0), "leader evicts under pressure", cancellationToken);
        var index = host.GetRequiredService<ReplicaGroupAppliers>().For(Group).AppliedIndex;
        foreach (var id in Three)
        {
            await cluster[id].GetRequiredService<ReplicaGroupAppliers>().For(Group).WaitAppliedAsync(index, cancellationToken)
                             .WaitAsync(Bound, TimeProvider.System, cancellationToken);
            _ = await Assert.That(cluster[id].GetRequiredService<ICacheStats>().EntryCount).IsEqualTo(0);
        }

        var audit = await GroupLogAudit.RunAsync(cluster, Group, Three, Bound, cancellationToken);
        _ = await Assert.That(audit.ClientEntries).IsEqualTo(2);
    }
}
