using System;
using System.Text.Json;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Node.Services;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks the management payload format independently of the HTTP listener.</summary>
public sealed class ClusterJsonTests
{
    /// <summary>Checks exact management JSON for escaped identities and values beyond the JavaScript safe integer range.</summary>
    [Test]
    public async Task ManagementNumbersRoundTripAsStrings()
    {
        const string nodeId = "rack/+?%#\u00e9";
        var view = new Topology
        {
            Members = [new Member { NodeId = nodeId }],
            CatalogRevision = ulong.MaxValue,
            ReplicaCount = 3,
            DataGroups = [],
            Ranges = [new KeyRange(new RangeRoute(Guid.Empty, 1UL << 63, (UInt128)1 << 64, Guid.Empty, ulong.MaxValue))],
        };
        var json = JsonSerializer.Serialize(view, ClusterJsonContext.Default.Topology);
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        _ = await Assert.That(root.GetProperty("members")[0].GetProperty("nodeId").GetString()).IsEqualTo(nodeId);
        _ = await Assert.That(root.GetProperty("replicaCount").GetInt32()).IsEqualTo(3);
        _ = await Assert.That(root.GetProperty("catalogRevision").GetString()).IsEqualTo("18446744073709551615");
        var range = root.GetProperty("ranges")[0];
        _ = await Assert.That(range.GetProperty("startInclusive").GetString()).IsEqualTo("9223372036854775808");
        _ = await Assert.That(range.GetProperty("endExclusive").GetString()).IsEqualTo("18446744073709551616");
        _ = await Assert.That(range.GetProperty("ownershipEpoch").GetString()).IsEqualTo("18446744073709551615");
    }
}
