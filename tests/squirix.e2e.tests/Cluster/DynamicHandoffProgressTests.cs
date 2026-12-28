using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using Squirix.Testing.ClusterHosting.Cluster;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks the distinction between planning limits and observed transfer boundaries.</summary>
[Property("Suite", "Smoke")]
public sealed class DynamicHandoffProgressTests
{
    private const string Identity = "11111111111111111111111111111111 22222222222222222222222222222222 33333333333333333333333333333333";
    private const string Marker = "Debug: Squirix.Server.ClusterRuntime.Handoff[4102] RangeHandoffSample ";

    /// <summary>Rejects unsupported phases and invalid planning limits.</summary>
    /// <param name="phase">The phase label.</param>
    /// <param name="limits">The key and byte fields.</param>
    [Test]
    [Arguments("unknown", "1 4096")]
    [Arguments("limited-plan-budget", "0 4096")]
    [Arguments("limited-plan-budget", "16 0")]
    public async Task InvalidSamplesStillFail(string phase, string limits)
    {
        var line = $"{Marker}{phase} {Identity} 1 {limits}";
        InvalidDataException? failure = null;
        try
        {
            DynamicHandoffProgress.Read(line, []);
        }
        catch (InvalidDataException error)
        {
            failure = error;
        }

        _ = await Assert.That(failure).IsNotNull();
    }

    /// <summary>Planning cannot supply a missing image or change the measured stall.</summary>
    [Test]
    public async Task PlanDoesNotCountAsTransfer()
    {
        var batches = new Dictionary<Guid, DynamicHandoffProgress.Batch>();
        DynamicHandoffProgress.Read($"{Marker}limited-plan-budget {Identity} 1 16 65536", batches);
        var batch = batches[Guid.ParseExact("33333333333333333333333333333333", "N")];
        _ = await Assert.That(batch.StallMs).IsNull();
        _ = await Assert.That(batch.Describe(null)["keys"]).IsNull();
        DynamicHandoffProgress.Read($"{Marker}begun {Identity} 2 0 0", batches);
        DynamicHandoffProgress.Read($"{Marker}frozen {Identity} 3 0 0", batches);
        DynamicHandoffProgress.Read($"{Marker}target-ready {Identity} 5 0 0", batches);
        DynamicHandoffProgress.Read($"{Marker}decision {Identity} 6 0 0", batches);
        DynamicHandoffProgress.Read($"{Marker}target-applied {Identity} 7 0 0", batches);
        DynamicHandoffProgress.Read($"{Marker}activated {Identity} 8 0 0", batches);
        _ = await Assert.That(batch.StallMs).IsNull();
        DynamicHandoffProgress.Read($"{Marker}image {Identity} 4 3 128", batches);
        var stall = batch.StallMs;
        _ = await Assert.That(stall).IsNotNull();
        DynamicHandoffProgress.Read($"{Marker}limited-plan-budget {Identity} 9 1 4096", batches);
        _ = await Assert.That(batch.StallMs).IsEqualTo(stall);
        _ = await Assert.That((batch.Keys, batch.Bytes)).IsEqualTo((3, 128L));
        var plans = batch.Describe(stall)["limitedPlans"]!.AsArray();
        _ = await Assert.That(plans.Count).IsEqualTo(2);
        _ = await Assert.That(plans[0]!["maxKeys"]!.GetValue<int>()).IsEqualTo(16);
        _ = await Assert.That(plans[1]!["maxBytes"]!.GetValue<long>()).IsEqualTo(4096L);
    }
}
