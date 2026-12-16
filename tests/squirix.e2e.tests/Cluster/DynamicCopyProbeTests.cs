using System.Text.Json;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks that recovery diagnostics never substitute a different copy for the expected voter.</summary>
[Property("Suite", "Smoke")]
public sealed class DynamicCopyProbeTests
{
    /// <summary>Only the requested group's ready replica with zero lag can satisfy the wait.</summary>
    [Test]
    public async Task RequiresExactCaughtUpCopy()
    {
        using var details = JsonDocument.Parse(
            """{"replicaGroups":[""" +
            """{"groupId":"other","copies":[{"nodeId":"old","state":"ready","lagEntries":0}]},""" +
            """{"groupId":"target","copies":[""" +
            """{"nodeId":"fresh","state":"ready","lagEntries":0},""" +
            """{"nodeId":"old","state":"ready","lagEntries":1},""" +
            """{"nodeId":"joining","state":"catching-up","lagEntries":0}]},""" +
            """{"groupId":"follower","copies":[]}]}""");
        var view = details.RootElement;
        _ = await Assert.That(DynamicCopyProbe.Inspect(view, "target", "fresh").Current).IsTrue();
        _ = await Assert.That(DynamicCopyProbe.Inspect(view, "target", "old").Current).IsFalse();
        _ = await Assert.That(DynamicCopyProbe.Inspect(view, "target", "joining").Current).IsFalse();
        _ = await Assert.That(DynamicCopyProbe.Inspect(view, "target", "missing").Current).IsFalse();
        _ = await Assert.That(DynamicCopyProbe.Inspect(view, "follower", "old").Current).IsFalse();
        _ = await Assert.That(DynamicCopyProbe.Inspect(view, "missing", "old").Current).IsFalse();
    }
}
