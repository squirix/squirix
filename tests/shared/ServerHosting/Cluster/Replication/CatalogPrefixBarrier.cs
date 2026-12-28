using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

internal static class CatalogPrefixBarrier
{
    internal static async Task WaitForSharedPrefixAsync(IServiceProvider leader, IServiceProvider backup, string group, CancellationToken token)
    {
        var replicas = leader.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(replicas.TryGetLog(group, out var log)).IsTrue();
        var commit = (await log!.GetStatusAsync(token)).CommitIndex;
        _ = await Assert.That(commit).IsGreaterThan(1UL);
        var committedTerm = await log.GetTermAtAsync(commit, token);
        var observer = backup.Require<ReplicaGroupRegistry>();
        await (observer, group, commit, committedTerm).WaitUntilValueAsync(
            static async (state, stopping) => state.observer.TryGetLog(state.group, out var copy) && (await copy.GetStatusAsync(stopping)).LastLogIndex >= state.commit &&
                                              await copy.GetTermAtAsync(state.commit, stopping) == state.committedTerm,
            TimeSpan.FromSeconds(25),
            token);
    }
}
