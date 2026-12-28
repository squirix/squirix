using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Verifies effective voter masks in the write and read quorum implementations.</summary>
public sealed class ReplicaVotingConfigurationTests
{
    private static readonly ReplicaVotingConfiguration Joint = new(5, 0b0_0111, 0b0_1011);

    /// <summary>After finalization only the new voter set is counted.</summary>
    [Test]
    public async Task FinalConfigurationExcludesOldVoter()
    {
        var final = new ReplicaVotingConfiguration(5, 0b0_1011, 0b0_1011);
        var progress = new ReplicaCommitQuorum(in final);
        progress.Admit(0, 15);
        progress.Admit(2, 15);
        _ = await Assert.That(progress.FindCommitIndex(10, 15)).IsEqualTo(10UL);

        progress.Admit(3, 15);
        _ = await Assert.That(progress.FindCommitIndex(10, 15)).IsEqualTo(15UL);
    }

    /// <summary>A commit cannot pass the smaller durable prefix supported by both majorities.</summary>
    [Test]
    public async Task JointCommitUsesCommonDurablePrefix()
    {
        var progress = new ReplicaCommitQuorum(in Joint);
        progress.Admit(0, 15);
        progress.Admit(2, 14);
        progress.Admit(3, 12);
        progress.Admit(4, 100);
        _ = await Assert.That(progress.FindCommitIndex(10, 15)).IsEqualTo(12UL);
    }

    /// <summary>Acknowledgements from a learner or one older or newer majority are insufficient.</summary>
    /// <param name="other">The old-only, new-only or learner slot.</param>
    [Test]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    public async Task SingleMajorityCannotCommit(int other)
    {
        var progress = new ReplicaCommitQuorum(in Joint);
        progress.Admit(0, 11);
        progress.Admit(other, 11);
        _ = await Assert.That(progress.FindCommitIndex(10, 11)).IsEqualTo(10UL);

        progress.Admit(1, 11);
        _ = await Assert.That(progress.FindCommitIndex(10, 11)).IsEqualTo(11UL);
    }
}
