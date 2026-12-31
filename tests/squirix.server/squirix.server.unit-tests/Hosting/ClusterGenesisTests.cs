using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Verifies public bootstrap configuration against the production range catalog.</summary>
public sealed class ClusterGenesisTests
{
    /// <summary>Founding hosts agree on JSON and placement regardless of input order.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CanonicalManifestLoadsThroughStartup(CancellationToken token)
    {
        var a = Member("a", 1);
        var b = Member("b", 2);
        var c = Member("c", 3);
        var json = Genesis.CreateManifest(Options([c, a, b]));
        var reordered = Genesis.CreateManifest(Options([b, c, a]));
        _ = await Assert.That(string.Equals(json, reordered, StringComparison.Ordinal)).IsTrue();
        using var settings = new TempDirectory("public-genesis");
        var path = Path.Join(settings, "genesis.json");
        await Genesis.SaveManifestAsync(path, Options([c, a, b]), token);
        _ = await Assert.That(await File.ReadAllTextAsync(path, token)).IsEqualTo(json);
        var options = new SquirixServerOptions { GenesisManifestPath = path, ReplicaCount = 3, NodeId = "a" };
        var (manifest, _) = await CatalogHosting.ReadStartupIdentityAsync(options, null, token);
        var memory = new SquirixServerOptions { Genesis = Options([b, c, a]), ReplicaCount = 3, NodeId = "a" };
        var (direct, _) = await CatalogHosting.ReadStartupIdentityAsync(memory, null, token);
        _ = await Assert.That(CatalogGenesisStore.ComputeDigest(direct!)).IsEqualTo(CatalogGenesisStore.ComputeDigest(manifest!));
        _ = await Assert.That(manifest!.RequireMember("a").Incarnation).IsEqualTo(a.Incarnation);
        _ = await Assert.That(manifest.NamespaceCapacity).IsEqualTo(1000);
        _ = await Assert.That(manifest.PlacementBudget!.Hosts[0].Foreground!.ControlP99Ticks).IsEqualTo(50L);
        _ = await Assert.That(RangeGroupAdmission.Initial(manifest).Length).IsEqualTo(8);
    }

    /// <summary>A full founding host still admits its last replica slot.</summary>
    /// <param name="groups">The number of initial groups.</param>
    [Test]
    [Arguments(1)]
    [Arguments(64)]
    public async Task InitialGroupBounds(int groups)
    {
        var a = Member("a", 1);
        var b = Member("b", 2);
        var c = Member("c", 3);
        var json = Genesis.CreateManifest(Options([a, b, c], groups));
        var manifest = JsonSerializer.Deserialize(json, CatalogGenesisJsonContext.Default.GenesisManifest)!.Canonicalize();
        var plans = RangeGroupAdmission.Initial(manifest);
        _ = await Assert.That(plans.Length).IsEqualTo(groups);
        var ids = new HashSet<Guid>();
        foreach (var plan in plans)
        {
            _ = await Assert.That(ids.Add(plan.GroupId)).IsTrue();
            _ = await Assert.That(plan.Voters.Length).IsEqualTo(3);
        }
    }

    /// <summary>The catalog identity space exceeds the capacity of a single founding host.</summary>
    [Test]
    public async Task CatalogLimitExceedsFoundingCapacity()
    {
        var members = ImmutableArray.Create(Member("a", 1), Member("b", 2), Member("c", 3));
        var json = Genesis.CreateManifest(Options(members));
        var manifest = JsonSerializer.Deserialize(json, CatalogGenesisJsonContext.Default.GenesisManifest)!;
        var plans = RangeGroupAllocation.CreatePlans(manifest with { InitialGroups = 256 }, 256);
        _ = await Assert.That(plans.Length).IsEqualTo(256);
        _ = await Assert.That(plans[255].GroupId).IsEqualTo(RangeGroupAllocation.InitialGroupId(manifest.ClusterId, 255));
        Reject(Options(members, 65));
        Reject(Options(members, 256));
    }

    /// <summary>Disabled controls preserve legacy JSON and each enabled control survives canonicalization independently.</summary>
    /// <param name="transfers">Whether to retain leadership transfers.</param>
    /// <param name="evaluations">Whether to retain placement evaluations.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task ManualControlsAreIndependent(bool transfers, bool evaluations)
    {
        var options = Options([Member("a", 1), Member("b", 2), Member("c", 3)], transfers: transfers, evaluations: evaluations);
        var json = Genesis.CreateManifest(options);
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        _ = await Assert.That(root.TryGetProperty("EnableLeadershipTransfers", out _)).IsEqualTo(transfers);
        _ = await Assert.That(root.TryGetProperty("EnablePlacementEvaluations", out _)).IsEqualTo(evaluations);
        var manifest = JsonSerializer.Deserialize(json, CatalogGenesisJsonContext.Default.GenesisManifest)!.Canonicalize();
        _ = await Assert.That(manifest.EnableLeadershipTransfers).IsEqualTo(transfers);
        _ = await Assert.That(manifest.EnablePlacementEvaluations).IsEqualTo(evaluations);
    }

    /// <summary>A fourth data replica has no vote in the metadata group.</summary>
    [Test]
    public async Task DataMemberHasNoMetadataVote()
    {
        var options = Options([Member("a", 1), Member("b", 2), Member("c", 3), Member("d", 4, false)], 1, 4);
        var manifest = JsonSerializer.Deserialize(Genesis.CreateManifest(options), CatalogGenesisJsonContext.Default.GenesisManifest)!;
        _ = await Assert.That(manifest.Voters.Length).IsEqualTo(3);
        _ = await Assert.That(manifest.DataMembers[0].NodeId).IsEqualTo("d");
        _ = await Assert.That(RangeGroupAdmission.Initial(manifest)[0].Voters.Length).IsEqualTo(4);
    }

    /// <summary>Any three surviving RF5 founders must retain both data and catalog quorum.</summary>
    /// <param name="first">First unavailable founder.</param>
    /// <param name="second">Second unavailable founder.</param>
    [Test]
    [Arguments("a", "b")]
    [Arguments("a", "c")]
    [Arguments("a", "d")]
    [Arguments("a", "e")]
    [Arguments("b", "c")]
    [Arguments("b", "d")]
    [Arguments("b", "e")]
    [Arguments("c", "d")]
    [Arguments("c", "e")]
    [Arguments("d", "e")]
    public async Task Rf5RetainsCatalogQuorumAfterTwoFailures(string first, string second)
    {
        var founders = ImmutableArray.Create(Member("a", 1), Member("b", 2), Member("c", 3), Member("d", 4, false), Member("e", 5, false));
        var json = Genesis.CreateManifest(Options(founders, 1, 5));
        var manifest = JsonSerializer.Deserialize(json, CatalogGenesisJsonContext.Default.GenesisManifest)!.Canonicalize();
        var data = RangeGroupAdmission.Initial(manifest)[0].Voters;
        var catalog = new CatalogReplicaLocator(manifest, static () => null).GetInitialMetadataVoters();

        _ = await Assert.That(data.Length).IsEqualTo(5);
        _ = await Assert.That(HasQuorum(data, first, second)).IsTrue();
        _ = await Assert.That(HasQuorum(catalog, first, second)).IsTrue()
            .Because($"the same three survivors must retain catalog quorum after losing {first} and {second}");
    }

    /// <summary>Reusing the original RF5 settings must preserve the voter set committed on the volume.</summary>
    /// <param name="legacy">Whether to seed an existing three-voter cluster.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Rf5RestartPreservesCommittedQuorum(bool legacy, CancellationToken token)
    {
        using var root = new TempDirectory("rf5-restart");
        var founders = ImmutableArray.Create(Member("a", 1), Member("b", 2), Member("c", 3), Member("d", 4, false), Member("e", 5, false));
        var settings = Options(founders, 1, 5);
        var options = new SquirixServerOptions { NodeId = "a", ReplicaCount = 5, Genesis = settings };
        var persistence = new PersistenceOptions { DataDir = root };
        var (fresh, _) = await CatalogHosting.ReadStartupIdentityAsync(options, persistence, token);
        _ = await Assert.That(fresh!.Voters.Length).IsEqualTo(5);
        _ = await Assert.That(ReplicaVotingConfiguration.Stable(fresh.Voters.Length).HasQuorum(0b11)).IsFalse();

        var initial = legacy ? fresh with { Voters = fresh.Voters[..3], DataMembers = fresh.Voters[3..] } : fresh;
        using (var volume = await RangeVolume.OpenAsync(root, initial.ClusterId, token))
            _ = await new CatalogGenesisStore(volume.DataDirectory).AuthorizeAsync("a", initial, token);

        var (restored, _) = await CatalogHosting.ReadStartupIdentityAsync(options, persistence, token);
        _ = await Assert.That(restored!.Voters.Length).IsEqualTo(legacy ? 3 : 5);
        _ = await Assert.That(CatalogGenesisStore.ComputeDigest(restored)).IsEqualTo(CatalogGenesisStore.ComputeDigest(initial));
    }

    /// <summary>Invalid founding assignments must fail before emitting any JSON.</summary>
    [Test]
    public void RejectsInvalidFounders()
    {
        var a = Member("a", 1);
        var b = Member("b", 2);
        var c = Member("c", 3);
        Reject(Options([a, b, Member("c", 1)]));
        Reject(Options([a, b, Member("c", 3, peer: a.PeerAddress)]));
        Reject(Options([a, b, Member("c", 3, false)]));
#pragma warning disable CS8625 // Exercise runtime validation of required budgets supplied by nullable-oblivious callers.
        Reject(Options([a, b, Member("c", 3, null, Resources(1))]));
        Reject(Options([a, b, Member("c", 3, Resources(1000), null)]));
#pragma warning restore CS8625
        Reject(Options([a, b, Member("c", 3, domain: "a")]));
        Reject(Options([a, b, Member("c", 3, domain: new string('x', 65536))]));
        Reject(Options([a, b, c], replicas: 4));
        Reject(Options([a, b, c], 0));
        Reject(Options([a, b, c], 257));
    }

    private static bool HasQuorum(ImmutableArray<string> voters, string first, string second)
    {
        ulong replies = 0;
        for (var slot = 0; slot < voters.Length; slot++)
        {
            if (!string.Equals(voters[slot], first, StringComparison.Ordinal) && !string.Equals(voters[slot], second, StringComparison.Ordinal))
                replies |= 1UL << slot;
        }

        return ReplicaVotingConfiguration.Stable(voters.Length).HasQuorum(replies);
    }

    private static void Reject(GenesisOptions options) =>
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(options, static value => _ = Genesis.CreateManifest(value));

    private static GenesisOptions Options(ImmutableArray<GenesisMember> nodes, int groups = 8, int replicas = 3, bool transfers = false, bool evaluations = false) => new()
    {
        ClusterId = new Guid(1234, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
        ReplicaCount = replicas,
        InitialGroupCount = groups,
        MaxDataGroups = 256,
        MinimumFailureDomains = 3,
        MinimumSurvivingReplicas = replicas - 1,
        NamespaceCapacity = 1000,
        Members = nodes,
        EnableLeadershipTransfers = transfers,
        EnablePlacementEvaluations = evaluations,
    };

    private static GenesisMember Member(string id, int volume, bool voter = true, string? domain = null, Uri? peer = null) =>
        Member(id, volume, Resources(1000), Resources(1), voter, domain, peer);

    private static GenesisMember Member(string id, int volume, ResourceBudget capacity, ResourceBudget demand, bool voter = true, string? domain = null, Uri? peer = null) => new()
    {
        NodeId = id,
        Incarnation = new Guid(volume, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
        HostId = id,
        FailureDomain = domain ?? id,
        IsMetadataVoter = voter,
        PeerAddress = peer ?? new Uri($"https://{id}.example:5100"),
        NativeAddress = new Uri($"https://{id}.example:6000"),
        RespAddress = new Uri($"rediss://{id}.example:7200"),
        Capacity = capacity,
        ReplicaDemand = demand,
        MaxPreferredLeaders = 32,
        MaxReplicas = 64,
        ForegroundBudget = new ForegroundBudget { BaselineP99LatencyTicks = 50, BaselineRequestsPerSecond = 100, DiskWriteBytesPerSecond = 1000 },
    };

    private static ResourceBudget Resources(long units) => new(units, units, units, units, units);
}
