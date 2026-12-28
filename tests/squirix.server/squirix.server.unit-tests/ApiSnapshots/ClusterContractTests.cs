using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.ApiSnapshots;

/// <summary>Checks public contracts that the CLR signature snapshot cannot represent.</summary>
public sealed class ClusterContractTests
{
    /// <summary>Changing an authorization value or the bytes of a previously issued reference requires explicit review.</summary>
    /// <param name="token">Cancels the snapshot read.</param>
    [Test]
    public async Task MatchesClusterContracts(CancellationToken token)
    {
        string[] routes =
        [
            "/cluster/v1/groups",
            "/cluster/v1/placement/host",
            "/cluster/v1/placement",
            "/cluster/v1/placement/pause",
            "/cluster/v1/placement/resume",
            "/cluster/v1/replica-assignments",
            "/cluster/v1/expansions",
            "/cluster/v1/removals",
            "/cluster/v1/leadership-transfers",
            "/cluster/v1/placement/evaluations",
        ];
        var actual = new HashSet<string>(StringComparer.Ordinal);
        var permissions = new HashSet<ClusterCommandKind>();
        foreach (var route in routes)
        {
            var (kind, method) = ClusterCommandBody.Route(route);
            _ = await Assert.That(kind).IsNotEqualTo(ClusterCommandKind.None);
            _ = await Assert.That(permissions.Add(kind)).IsTrue();
            _ = actual.Add($"{method} {route} {kind:G} {kind:D}");
        }

        _ = await Assert.That(permissions.Count).IsEqualTo(Enum.GetValues<ClusterCommandKind>().Length - 1);
        var cluster = new Guid([0x33, 0x22, 0x11, 0, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff]);
        var operation = new Guid([0xcc, 0xdd, 0xee, 0xff, 0xaa, 0xbb, 0x88, 0x99, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11, 0]);
        var tokens = new ClusterPageTokens();
        foreach (var kind in Enum.GetValues<ClusterOperationKind>())
        {
            if (kind == ClusterOperationKind.None)
                continue;

            var key = new OperationKey(cluster, kind, operation, 0x0102030405060708UL);
            var reference = key.Encode();
            _ = actual.Add($"REF {kind:G} {reference}");
            var lookup = ClusterHttpQuery.Parse("operations/" + reference, "consistency=confirmed", tokens);
            _ = await Assert.That(lookup!.Query.OperationKey).IsEqualTo(key);
            _ = await Assert.That(lookup.Query.RequireCatalogQuorum).IsTrue();
        }

        var path = PathKit.Combine(AppContext.BaseDirectory, "ApiSnapshots", "ClusterManagement.golden.txt");
        await GoldenSnapshotAssert.MatchesAsync(actual, path, token);
    }
}
