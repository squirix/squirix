using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Storage.Replication;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Starts real mTLS listeners for the metadata voters before any data groups exist.</summary>
[ExecutionPriority(Priority.High)]
[Category("CatalogHosting")]
public sealed class CatalogElectionHostingTests : NodeIntegrationTestBase
{
    /// <summary>Bootstrap diagnostics distinguish a pending current-term commit from a missing catalog proof.</summary>
    [Test]
    public async Task BootstrapReportsProofBlocker()
    {
        var plan = new CatalogGroupPlan(Id(1), Id(2), "n1", ["n1", "n2", "n3"]);
        var voting = new ReplicaVotingRecord(2, 1, plan.Voters, ReplicaVotingConfiguration.Stable(plan.Voters.Length));
        var status = new FollowerLogStatus(plan.StorageId, default, 1, 3, "n1", 4, 3, 3, 3, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = voting,
        };

        _ = await Assert.That(CatalogElectionDiagnostics.ProofStatus(plan, in status, 2)).IsEqualTo("no-current-term-commit");
        var committed = status with { CommitIndex = 4 };
        _ = await Assert.That(CatalogElectionDiagnostics.ProofStatus(plan, in committed, 3)).IsEqualTo("proof-not-recorded");
        var pending = status with { CommitIndex = 1, LastAppliedIndex = 1 };
        _ = await Assert.That(CatalogElectionDiagnostics.ProofStatus(plan, in pending, 1)).IsEqualTo("configuration-uncommitted");
    }
}
