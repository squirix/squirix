using System;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.TestKit;
using Squirix.Transport;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Checks discovery, point routing, scan ownership and batch bounds for the native range protocol.</summary>
public sealed class NativeRangeTopologyTests
{
    private const string A = "https://localhost:55811/";
    private const string B = "https://localhost:55812/";
    private const string Child = "00000000000000000000000000000005";
    private const string Cluster = "00000000000000000000000000000001";
    private const string First = "00000000000000000000000000000006";
    private const string Key = "key{tag}";
    private const string Other = "other{tag}";
    private const string Parent = "00000000000000000000000000000004";
    private const string Second = "00000000000000000000000000000007";
    private const string Source = "00000000000000000000000000000002";
    private const string Target = "00000000000000000000000000000003";

    /// <summary>Collision cuts can redirect to a later attempt or the exact source suffix, never an arbitrary attempt.</summary>
    [Test]
    public async Task ChecksAttemptAndAuthorityAtEqualHash()
    {
        var response = Describe();
        var hash = RangePartitioner.Hash(Key);
        response.Overlays.Add(Overlay(First, hash));
        response.Overlays.Add(Overlay(Second, hash));
        var view = Parse(response);
        var route = view.RouteFor(Key)!.Value;
        var stamp = route.Hint.Range!;
        _ = await Assert.That(route.Address.AbsoluteUri).IsEqualTo(B);
        _ = await Assert.That(stamp).IsEqualTo(new NativeRangeStamp(Guid.ParseExact(Cluster, "N"), Guid.ParseExact(Parent, "N"), 8, Guid.ParseExact(First, "N"), hash));
        _ = await Assert.That(view.GroupFor(Key)).IsEqualTo(Target);
        _ = await Assert.That(view.MayServe(Key, Target)).IsTrue();
        _ = await Assert.That(view.MayServe(Key, Source)).IsTrue();
        _ = await Assert.That(view.ServingGroups().AsSpan().SequenceEqual([Source, Target])).IsTrue();
        _ = await Assert.That(view.CanRemoveAtomically([Key])).IsFalse();
        var next = route.Hint with { Range = stamp with { Attempt = Guid.ParseExact(Second, "N") } };
        var suffix = new ClusterDirectHint(Source, 1, 3) { Range = stamp with { Configuration = 7, Attempt = Guid.Empty } };
        _ = await Assert.That(view.AcceptsRedirect(Key, in route, Redirect(B, in next))).IsTrue();
        _ = await Assert.That(view.AcceptsRedirect(Key, in route, Redirect(A, in suffix))).IsTrue();
        _ = await Assert.That(view.AcceptsRedirect(Other, in route, Redirect(B, in next))).IsFalse();
        _ = await Assert.That(view.AcceptsRedirect(Key, in route, Redirect(A, in next))).IsFalse();
        _ = await Assert.That(view.AcceptsRedirect(Key, in route, Redirect(B, next with { Term = 2 }))).IsFalse();
        foreach (var invalid in new[]
                 {
                     stamp with { Configuration = 7 },
                     stamp with { Attempt = Guid.ParseExact(Child, "N") },
                     stamp with { Cluster = Guid.ParseExact(Target, "N") },
                     stamp with { RangeId = Guid.ParseExact(Child, "N") },
                     stamp with { Hash = hash + 1 },
                 })
            _ = await Assert.That(view.AcceptsRedirect(Key, in route, Redirect(B, next with { Range = invalid }))).IsFalse();
    }

    /// <summary>Published prefixes may advance only on a newer catalog, independently of base-map revisions.</summary>
    [Test]
    public async Task NeverRollsBackPublishedPrefix()
    {
        var response = Describe();
        var before = Parse(response);
        response.Overlays.Add(Overlay(First, RangePartitioner.Hash(Key) + 1));
        _ = await Assert.That(Parse(response).CanReplace(before)).IsFalse();
        response.Revision++;
        var partial = Parse(response);
        _ = await Assert.That(partial.CanReplace(before)).IsTrue();
        _ = await Assert.That(partial.MayServe(Key, Source)).IsFalse();
        _ = await Assert.That(partial.MayServe(Key, Target)).IsTrue();
        response.Revision++;
        response.Overlays.Clear();
        _ = await Assert.That(Parse(response).CanReplace(partial)).IsFalse();
        _ = await Assert.That(partial.GroupFor(Key)).IsEqualTo(Target);
    }

    /// <summary>One stale hint cannot hide a new leader in an independent group.</summary>
    [Test]
    public async Task ReconcilesIndependentTerms()
    {
        var response = Describe();
        response.Groups[0].LeaderTerm = 8;
        var before = Parse(response);
        response.Groups[0].LeaderTerm = 7;
        response.Groups[0].LeaderNodeId = "b";
        response.Groups[1].LeaderTerm = 5;
        response.Groups[1].LeaderNodeId = "a";
        var next = Parse(response).RetainTermBounds(before);
        _ = await Assert.That(next.CanReplace(before)).IsTrue();
        _ = await Assert.That(next.RouteFor(Key)?.Hint.Term).IsEqualTo(8UL);
        _ = await Assert.That(next.LeaderFor(Source)?.AbsoluteUri).IsEqualTo(A);
        _ = await Assert.That(next.LeaderFor(Target)?.AbsoluteUri).IsEqualTo(A);
        response.Revision++;
        response.Groups[0].Configuration++;
        var replaced = Parse(response).RetainTermBounds(before);
        _ = await Assert.That(replaced.CanReplace(before)).IsTrue();
        _ = await Assert.That(replaced.LeaderFor(Source)).IsNull();
    }

    /// <summary>One leader can change without rewriting ownership or dropping the other group's term floor.</summary>
    [Test]
    public async Task RefreshesLeadersWithoutChangingOwnership()
    {
        var response = Describe();
        var before = Parse(response);
        response.Groups[0].LeaderNodeId = "b";
        _ = await Assert.That(Parse(response).CanReplace(before)).IsFalse();
        response.Groups[0].LeaderTerm++;
        var after = Parse(response);
        _ = await Assert.That(after.CanReplace(before)).IsTrue();
        _ = await Assert.That(before.CanReplace(after)).IsFalse();
        _ = await Assert.That(after.RouteFor(Key)?.Address.AbsoluteUri).IsEqualTo(B);
        response.Groups[0].LeaderNodeId = string.Empty;
        response.Groups[0].LeaderTerm = 0;
        var unknown = Parse(response).RetainTermBounds(after);
        _ = await Assert.That(unknown.RouteFor(Key)).IsNull();
        _ = await Assert.That(before.CanReplace(unknown)).IsFalse();
        response.Nodes[0].Incarnation = First;
        _ = await Assert.That(Parse(response).CanReplace(after)).IsFalse();
    }

    /// <summary>Rejects inconsistent discovery fields before publishing a view.</summary>
    [Test]
    public async Task RejectsInvalidRangeDiscovery()
    {
        foreach (var corrupt in new Action<ClusterTopologyResponse>[]
                 {
                     static r => r.MapRevision = 0,
                     static r => r.MapRevision = r.Revision + 1,
                     static r => r.Nodes[0].Incarnation = r.Nodes[1].Incarnation,
                     static r => r.Groups[0].Configuration = 0,
                     static r => r.Ranges[0].EndSlot = 1,
                     static r => r.Ranges[0].Start = Boundary(1),
                     static r => r.Ranges[0].End = Boundary(ulong.MaxValue),
                     static r => r.Retired.Add(Parent),
                     static r => r.Overlays.Add(Overlay(First, 8)),
                     static r => r.Overlays.Add(Overlay(Second, 3)),
                     static r => r.Overlays[0].Parent = Child,
                     static r => r.Overlays[0].Target = Source,
                 })
        {
            var response = Describe();
            response.Overlays.Add(Overlay(First, 4));
            corrupt(response);
            var error = ExceptionAssert.For<SquirixTransportException>().Throws(response, static value => _ = Parse(value));
            _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DataLoss);
        }
    }

    /// <summary>A full discovery over a gap replaces the entire range and permanently fences the old identity.</summary>
    [Test]
    public async Task ReplacesCoverageAcrossMissedRevisions()
    {
        var response = Describe();
        var original = Parse(response);
        _ = await Assert.That(original.RouteFor(Key)!.Value.Hint.Range!.Cluster).IsEqualTo(Guid.ParseExact(Cluster, "N"));
        _ = await Assert.That(original.CanRemoveAtomically([Key, Other])).IsTrue();
        var cut = Math.Max(RangePartitioner.Hash(Key), RangePartitioner.Hash(Other));
        var right = cut == RangePartitioner.Hash(Key) ? Key : Other;
        var left = string.Equals(right, Key, StringComparison.Ordinal) ? Other : Key;
        response.Revision = 15;
        response.MapRevision = 14;
        response.Ranges.Clear();
        response.Ranges.Add(Route(Child, 0, cut, 2));
        response.Ranges.Add(Route(First, cut, RangeBoundaryCodec.EndOfSpace, 2));
        _ = await Assert.That(Parse(response).CanReplace(original)).IsFalse();
        response.Retired.Add(Parent);
        var split = Parse(response);
        _ = await Assert.That(split.CanReplace(original)).IsTrue();
        _ = await Assert.That(split.CanRemoveAtomically([Key, Other])).IsFalse();
        _ = await Assert.That(split.RouteFor(right)?.Hint.Range?.RangeId).IsEqualTo(Guid.ParseExact(First, "N"));
        _ = await Assert.That(split.RouteFor(left)?.Hint.Range?.RangeId).IsEqualTo(Guid.ParseExact(Child, "N"));
        _ = await Assert.That(original.CanReplace(split)).IsFalse();

        response.Revision = 17;
        response.MapRevision = 16;
        response.Ranges.Clear();
        response.Ranges.Add(Route(Parent, 0, RangeBoundaryCodec.EndOfSpace, 3));
        response.Retired.Clear();
        response.Retired.Add(First);
        response.Retired.Add(Child);
        _ = await Assert.That(Parse(response).CanReplace(split)).IsFalse();
    }

    private static byte[] Boundary(UInt128 value)
    {
        var final = value == RangeBoundaryCodec.EndOfSpace;
        var bytes = new byte[final ? RangeBoundaryCodec.EndSize : RangeBoundaryCodec.FiniteSize];
        return RangeBoundaryCodec.TryWrite(bytes, value, final, out _) ? bytes : throw new InvalidOperationException();
    }

    private static ClusterTopologyResponse Describe() => new()
    {
        Version = 2,
        ClusterId = Cluster,
        Revision = 10,
        MapRevision = 6,
        Nodes =
        {
            new ClusterTopologyNode { NodeId = "a", NativeAddress = A, Incarnation = "0000000000000000000000000000000a" },
            new ClusterTopologyNode { NodeId = "b", NativeAddress = B, Incarnation = "0000000000000000000000000000000b" },
            new ClusterTopologyNode { NodeId = "c", NativeAddress = "https://localhost:55813/", Incarnation = "0000000000000000000000000000000c" },
        },
        Groups = { Group(Source, "a", 7), Group(Target, "b", 8) },
        Ranges = { Route(Parent, 0, RangeBoundaryCodec.EndOfSpace, 1) },
    };

    private static ClusterTopologyGroup Group(string id, string leader, ulong configuration) => new()
    {
        GroupId = id,
        LeaderNodeId = leader,
        LeaderTerm = 3,
        Configuration = configuration,
        Voters =
        {
            new ClusterTopologyVoter { NodeId = "a" },
            new ClusterTopologyVoter { NodeId = "b" },
            new ClusterTopologyVoter { NodeId = "c" },
        },
    };

    private static ClusterTopologyOverlay Overlay(string attempt, ulong hash) => new() { Parent = Parent, Target = Target, Attempt = attempt, ThroughHash = hash };

    private static NativeClusterTopology Parse(ClusterTopologyResponse response) => NativeClusterTopology.Parse(ClusterTopologyResponse.Parser.ParseFrom(response.ToByteArray()));

    private static ClusterNativeRedirect Redirect(string address, in ClusterDirectHint hint)
    {
        var redirect = new ClusterNativeRedirect { Address = address, Hint = hint };
        return ClusterNativeRedirect.Parser.ParseFrom(redirect.ToByteArray());
    }

    private static ClusterTopologyRange Route(string id, UInt128 start, UInt128 end, ulong epoch) => new()
    {
        RangeId = id,
        Start = Boundary(start),
        End = Boundary(end),
        Epoch = epoch,
        GroupId = Source,
    };
}
