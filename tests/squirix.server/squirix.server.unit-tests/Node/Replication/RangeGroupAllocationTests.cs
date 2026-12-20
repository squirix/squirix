using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks allocation identity, replay and voter layout independently of host admissions.</summary>
public sealed class RangeGroupAllocationTests
{
    private static readonly Guid Cluster = new("00000000-0000-0000-0000-000000000001");

    /// <summary>Initial group identities are independent of node names, preferred leader and replica count.</summary>
    [Test]
    public async Task InitialIdsSurviveDifferentVoterLayouts()
    {
        var rf3 = RangeGroupAllocation.CreatePlans(Manifest());
        var rf5 = RangeGroupAllocation.CreatePlans(Manifest() with { DataMembers = [Node("e"), Node("d")] });
        var renamed = RangeGroupAllocation.CreatePlans(Manifest() with { Voters = [Node("z"), Node("y"), Node("x")] });
        _ = await Assert.That(rf3.Length).IsEqualTo(3);
        _ = await Assert.That(rf5.Length).IsEqualTo(5);
        _ = await Assert.That(rf3[0].OperationId).IsEqualTo(new Guid("5e602ca1-a9f1-8965-9cc1-314ac129f661"));
        _ = await Assert.That(rf3[0].GroupId).IsEqualTo(new Guid("c93e0878-7074-88c0-905e-b2039c76d59a"));
        _ = await Assert.That(RangeGroupAllocation.InitialRangeId(Cluster, 0)).IsEqualTo(new Guid("c9dec408-6740-8de7-9b18-3381bb6e0b80"));
        for (int i = 0; i < rf3.Length; i++)
        {
            _ = await Assert.That(rf3[i].GroupId).IsEqualTo(rf5[i].GroupId);
            _ = await Assert.That(rf3[i].OperationId).IsEqualTo(renamed[i].OperationId);
            _ = await Assert.That(rf3[i].GroupId).IsEqualTo(renamed[i].GroupId);
        }
    }

    /// <summary>Multiple independent groups use the same physical voters, with rotating preferences.</summary>
    [Test]
    public async Task MoreGroupsThanNodesAndOnlineReplay()
    {
        var plans = RangeGroupAllocation.CreatePlans(Manifest(), 12);
        var ids = new HashSet<Guid>();
        _ = await Assert.That(plans.Length).IsEqualTo(12);
        for (int i = 0; i < plans.Length; i++)
        {
            var plan = plans[i];
            _ = await Assert.That(ids.Add(plan.GroupId)).IsTrue();
            _ = await Assert.That(ids.Add(plan.OperationId)).IsTrue();
            _ = await Assert.That(ids.Add(RangeGroupAllocation.InitialRangeId(Cluster, i))).IsTrue();
            _ = await Assert.That(plan.Voters.AsSpan().SequenceEqual(["a", "b", "c"])).IsTrue();
            _ = await Assert.That(plan.PreferredLeader).IsEqualTo(plan.Voters[i % 3]);
        }

        var operation = Guid.NewGuid();
        var online = RangeGroupAllocation.CreateOnline(Cluster, operation, "a", ["b", "c", "a"]);
        var retry = RangeGroupAllocation.CreateOnline(Cluster, operation, "a", ["c", "a", "b"]);
        _ = await Assert.That(online.Matches(retry)).IsTrue();
        _ = await Assert.That(ids.Add(online.GroupId)).IsTrue();
        var conflict = RangeGroupAllocation.CreateOnline(Cluster, operation, "b", ["a", "b", "d"]);
        _ = await Assert.That(online.GroupId).IsEqualTo(conflict.GroupId);
        _ = await Assert.That(online.Matches(conflict)).IsFalse();
    }

    /// <summary>Impossible counts and invalid voters fail before any group is returned.</summary>
    [Test]
    public async Task RejectsInvalidGroupInputs()
    {
        _ = await Assert.That(() => RangeGroupAllocation.CreatePlans(Manifest(), 0)).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeGroupAllocation.CreatePlans(Manifest(), 257)).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeGroupAllocation.CreateOnline(Cluster, Cluster, "d", ["a", "b", "c"])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeGroupAllocation.CreateOnline(Cluster, Cluster, "a", ["a", "b", "a"])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeGroupAllocation.CreateOnline(Cluster, Guid.Empty, "a", ["a", "b", "c"])).Throws<InvalidDataException>();
    }

    private static GenesisManifest Manifest() => new(GenesisManifest.CurrentVersion, Cluster, [Node("c"), Node("a"), Node("b")]);

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
}
