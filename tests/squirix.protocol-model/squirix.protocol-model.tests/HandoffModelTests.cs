using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Runs client histories across the source, target and catalog handoff barriers.</summary>
public sealed class HandoffModelTests
{
    /// <summary>Authority moves from source to target through an unavailable interval.</summary>
    /// <param name="barrier">The handoff barrier reached before either write.</param>
    /// <param name="reverse">Whether the target request arrives first.</param>
    [Test]
    [Arguments(0, false)]
    [Arguments(0, true)]
    [Arguments(1, false)]
    [Arguments(1, true)]
    [Arguments(2, false)]
    [Arguments(2, true)]
    [Arguments(3, false)]
    [Arguments(3, true)]
    [Arguments(4, false)]
    [Arguments(4, true)]
    public async Task ConditionalCreatesHaveOnlyOneAuthority(int barrier, bool reverse)
    {
        var scenario = new HandoffScenario();
        Reach(scenario, barrier);
        scenario.RestartLeaders();

        bool source;
        bool target;
        if (reverse)
        {
            target = scenario.CreateAtTarget(2);
            source = scenario.CreateAtSource(1);
        }
        else
        {
            source = scenario.CreateAtSource(1);
            target = scenario.CreateAtTarget(2);
        }

        _ = await Assert.That((source, target)).IsEqualTo((barrier == 0, barrier == 4));

        if (barrier < 4)
            Advance(scenario, barrier);
        var observed = await ReadTargetAsync(scenario);
        _ = await Assert.That(IsLegalCreateHistory(source, target, observed)).IsTrue();
    }

    /// <summary>An acknowledged write survives both failovers and an activation retry.</summary>
    [Test]
    public async Task AcknowledgedSourceWriteSurvivesCutover()
    {
        var scenario = new HandoffScenario();
        var acknowledged = scenario.CreateAtSource(41);
        scenario.Freeze();
        scenario.RestartLeaders();
        scenario.Stage();
        scenario.Decide();
        scenario.Activate();
        scenario.Activate();

        var observed = await ReadTargetAsync(scenario);
        _ = await Assert.That(acknowledged).IsTrue();
        _ = await Assert.That(observed).IsEqualTo(41);
    }

    /// <summary>The exporter waits for a committed freeze and its preceding writes to apply after election.</summary>
    [Test]
    public async Task ExportRejectsCommittedButUnappliedFence()
    {
        var scenario = new HandoffScenario();
        _ = await Assert.That(scenario.CreateAtSource(41)).IsTrue();
        scenario.Freeze(false);
        scenario.RestartSource(false);

        _ = await Assert.That(scenario.TryStage()).IsFalse();
        scenario.ApplySource();
        _ = await Assert.That(scenario.TryStage()).IsTrue();
        scenario.Decide();
        scenario.Activate();

        _ = await Assert.That(await ReadTargetAsync(scenario)).IsEqualTo(41);
    }

    /// <summary>A delayed completion cannot acknowledge a discarded command at a reused log index.</summary>
    [Test]
    public async Task ReusedIndexDoesNotAcknowledgeOldProposal()
    {
        var scenario = new HandoffScenario();
        var oldProposal = scenario.QueueWriteAtSource(8);
        scenario.RestartSource();
        _ = await Assert.That(scenario.SourceLastIndex).IsEqualTo(oldProposal.Index);
        _ = await Assert.That(scenario.SourceAcknowledges(oldProposal)).IsFalse();

        Reach(scenario, 4);
        _ = await Assert.That(await ReadTargetAsync(scenario)).IsEqualTo(0);
    }

    /// <summary>Target failover and redelivered activation preserve a target overwrite.</summary>
    [Test]
    public async Task TargetOverwriteSurvivesActivationRetry()
    {
        var scenario = new HandoffScenario();
        _ = await Assert.That(scenario.CreateAtSource(41)).IsTrue();
        Reach(scenario, 4);
        scenario.OverwriteAtTarget(42);
        scenario.RestartLeaders();
        scenario.Activate();

        _ = await Assert.That(scenario.CreateAtSource(99)).IsFalse();
        _ = await Assert.That(await ReadTargetAsync(scenario)).IsEqualTo(42);
    }

    /// <summary>The history oracle rejects two acknowledged creates even if the target returns one of their values.</summary>
    [Test]
    public async Task OracleRejectsDoubleCreate()
    {
        var scenario = new HandoffScenario();
        Reach(scenario, 4);
        var target = scenario.CreateAtTarget(2);
        var source = scenario.CreateAtSource(1, true);
        var observed = await ReadTargetAsync(scenario);

        _ = await Assert.That((source, target, observed)).IsEqualTo((true, true, 2));
        _ = await Assert.That(IsLegalCreateHistory(source, target, observed)).IsFalse();
    }

    /// <summary>The history oracle rejects loss of an acknowledged value after handoff.</summary>
    [Test]
    public async Task OracleRejectsLostAcknowledgement()
    {
        var scenario = new HandoffScenario();
        var acknowledged = scenario.CreateAtSource(1);
        scenario.Freeze();
        scenario.RestartLeaders();
        scenario.Stage(true);
        scenario.Decide();
        scenario.Activate();
        var observed = await ReadTargetAsync(scenario);

        _ = await Assert.That((acknowledged, observed)).IsEqualTo((true, 0));
        _ = await Assert.That(IsLegalCreateHistory(acknowledged, false, observed)).IsFalse();
    }

    private static async Task<int> ReadTargetAsync(HandoffScenario scenario)
    {
        var value = scenario.ReadTarget();
        _ = await Assert.That(value != null).IsTrue();
        return value.GetValueOrDefault();
    }

    private static bool IsLegalCreateHistory(bool source, bool target, int observed) =>
        (source, target) switch
        {
            (false, false) => observed == 0,
            (true, false) => observed == 1,
            (false, true) => observed == 2,
            (true, true) => false,
        };

    private static void Reach(HandoffScenario scenario, int barrier)
    {
        for (var step = 0; step < barrier; step++)
            Apply(scenario, step);
    }

    private static void Advance(HandoffScenario scenario, int barrier)
    {
        for (var step = barrier; step < 4; step++)
            Apply(scenario, step);
    }

    private static void Apply(HandoffScenario scenario, int step)
    {
        switch (step)
        {
            case 0:
                scenario.Freeze();
                break;
            case 1:
                scenario.Stage();
                break;
            case 2:
                scenario.Decide();
                break;
            case 3:
                scenario.Activate();
                break;
            default:
                throw new System.ArgumentOutOfRangeException(nameof(step));
        }
    }
}
