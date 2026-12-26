using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Direct routing when the source does not participate in the destination group.</summary>
public sealed class CatalogNativeRangeAuthorityTests
{
    private const string Key = "a{moving}";
    private static readonly CatalogGroupPlan Source = new(Id(10), Id(11), "n1", ["n1", "n2", "n3"]);
    private static readonly CatalogGroupPlan Target = new(Id(12), Id(13), "n4", ["n2", "n3", "n4"]);

    /// <summary>Routing never substitutes a local partition for an absent or incomplete catalog.</summary>
    [Test]
    public void MissingPlacementRefusesOwnership()
    {
        var view = CreateView();
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(Key, static key => _ = CatalogOwnerLocator.ResolveOwner(null, "default", key));
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(view with { Ranges = null }, static state => _ = CatalogOwnerLocator.ResolveOwner(state, "default", Key));
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(view with { Groups = null }, static state => _ = CatalogOwnerLocator.ResolveOwner(state, "default", Key));
    }

    /// <summary>Tuples in one range can have different owners only according to the committed handoff cursor.</summary>
    [Test]
    public async Task CommittedIntervalOverridesRangeOwner()
    {
        var view = CreateView();
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "default", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "z", Key)).IsEqualTo(Source.StorageId);
    }

    /// <summary>Discovery returns an ASK with the target term while the stable map still names the source.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RedirectsCompletedIntervalToRemoteLeader(CancellationToken token)
    {
        var view = CreateView();
        var authority = new CatalogNativeRangeAuthority(
            () => view,
            new FakeLeaderTable("n1", default) { Served = false },
            static (placement, _) => Task.FromResult<LeaderRoute?>(placement.Plan == Target ? new LeaderRoute("n4", 7) : null));
        var error = await RefusalAsync(authority, Hint(view, false, 9), token);
        _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ClusterNativeRedirect.Detail));
        var trailer = error.Error.Trailers[0];
        _ = await Assert.That(trailer.Key).IsEqualTo(ClusterNativeRedirect.Trailer);
        var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(trailer.Binary);
        _ = await Assert.That(redirect.Hint).IsEqualTo(Hint(view, true, 7));
        _ = await Assert.That(redirect.Address).IsEqualTo("https://n4.example:6000/");
        _ = await Assert.That(redirect.Hint.Range!.Hash).IsEqualTo(RangePartitioner.Hash(Key));
    }

    /// <summary>Remote hints never override newer client terms, voter membership or a concurrent cutover.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RejectsUnprovenRemoteRedirects(CancellationToken token)
    {
        var view = CreateView();
        LeaderRoute? observed = null;
        var authority = new CatalogNativeRangeAuthority(
            () => view, new FakeLeaderTable("n1", default) { Served = false }, (_, _) => Task.FromResult(observed));
        var hint = Hint(view, true, 7);
        _ = await Assert.That((await RefusalAsync(authority, in hint, token)).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
        observed = new LeaderRoute("n1", 8);
        _ = await Assert.That((await RefusalAsync(authority, in hint, token)).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
        observed = new LeaderRoute("n4", 6);
        _ = await Assert.That((await RefusalAsync(authority, in hint, token)).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);

        var pending = new TaskCompletionSource<LeaderRoute?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var resolving = new CatalogNativeRangeAuthority(
            () => view, new FakeLeaderTable("n1", default) { Served = false }, (_, _) => pending.Task);
        var refusal = RefusalAsync(resolving, in hint, token);
        view = PublishSuccessor(view);
        pending.SetResult(new LeaderRoute("n4", 8));
        _ = await Assert.That((await refusal).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
    }

    /// <summary>Publication extends only the served prefix and preserves the identity of the pending cleanup.</summary>
    [Test]
    public async Task PublicationStopsAtInclusiveTuple()
    {
        var prior = CreateView();
        var ranges = prior.Ranges!;
        var parent = ranges.Routes[0];
        var first = ranges.Metadata.Overlays[0];
        var change = new RangeChange(
            first.Plan,
            Id(34),
            1,
            1,
            [parent],
            [parent with { Id = Id(35), Owner = Target.GroupId, Epoch = 2 }])
        {
            After = HandoffBoundary.FromKey("default", "a{moving}"u8),
            Through = HandoffBoundary.FromKey("p", "a{moving}"u8),
        };
        var decided = new RangeDecision(change, 10)
        {
            Decision = 11,
            DecisionTerm = 3,
            Barrier = new HandoffLogPosition(6, 3),
            Ready = new HandoffLogPosition(7, 3),
            Digest = new string('b', 64),
        };
        var before = prior with { Revision = 11, Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [decided] } } };
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(before, "m", Key)).IsEqualTo(Source.StorageId);
        var pending = decided with { Applied = new HandoffLogPosition(8, 3), Published = 12, PublicationTerm = 3 };
        var metadata = ranges.Metadata with { Decisions = [pending], Overlays = [first, RangeBatchLedger.Overlay(pending)] };
        var view = before with { Revision = 12, Ranges = new RangeCatalogState(12, [parent], metadata) };
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "default", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "m", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "p", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "q", Key)).IsEqualTo(Source.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "z", Key)).IsEqualTo(Source.StorageId);
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key, Hint(prior, true, 7))).IsTrue();
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "m", Key, Hint(prior, true, 7))).IsFalse();
        var bounds = new RangeBatchFrontier.Bounds(RangeHandoffProof.Identity(view.ClusterId, pending.Change));
        _ = await Assert.That(bounds.Contains(AcorinRangePosition.For(new CacheKey("default", Key)))).IsFalse();
        _ = await Assert.That(bounds.Contains(AcorinRangePosition.For(new CacheKey("m", Key)))).IsTrue();
        _ = await Assert.That(bounds.Contains(AcorinRangePosition.For(new CacheKey("p", Key)))).IsTrue();
        _ = await Assert.That(bounds.Contains(AcorinRangePosition.For(new CacheKey("q", Key)))).IsFalse();
        var final = PublishSuccessor(view);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(final, "z", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(NativeRangeAuthority.Matches(final, "default", Key, Hint(prior, true, 7))).IsFalse();
    }

    /// <summary>Equal hashes use the exact namespace boundary, with the final decision made at the owner.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task RedirectRechecksPublishedRangeTuple(CancellationToken token)
    {
        var route = new RangeRoute(Id(41), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 5);
        var overlay = Overlay(in route);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [overlay], []);
        var view = CreateView() with { Ranges = new RangeCatalogState(7, [route], metadata) };
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "default", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "z", Key)).IsEqualTo(Source.StorageId);

        var fallback = new ClusterDirectHint(Source.StorageId, 5, 6)
        {
            Range = new NativeRangeStamp(view.ClusterId, route.Id, 1, Guid.Empty, RangePartitioner.Hash(Key)),
        };
        var change = false;
        var authority = new CatalogNativeRangeAuthority(
            () => view,
            new FakeLeaderTable("n1", default) { Served = false },
            (_, _) =>
            {
                if (change)
                    view = view with { Revision = 10, Ranges = view.Ranges with { Metadata = metadata with { Overlays = [] } } };
                return Task.FromResult<LeaderRoute?>(new LeaderRoute("n4", 7));
            });
        var error = await RefusalAsync(authority, in fallback, token);
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
        var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(error.Error.Trailers[0].Binary);
        var hint = redirect.Hint;
        _ = await Assert.That(hint.Range!.Attempt).IsEqualTo(overlay.Attempt);
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key, in hint)).IsTrue();
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "z", Key, in hint)).IsFalse();
        _ = await Assert.That(NativeRangeAuthority.Matches(
            view,
            "default",
            Key,
            hint with { Range = hint.Range with { Configuration = 2 } })).IsFalse();
        _ = await Assert.That(NativeRangeAuthority.Matches(
            view,
            "default",
            Key,
            hint with { Range = hint.Range with { Attempt = Id(44) } })).IsFalse();
        change = true;
        var stale = await RefusalAsync(authority, in fallback, token);
        _ = await Assert.That(stale.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key, in hint)).IsFalse();
        var clear = fallback with { Range = fallback.Range with { ClearRevision = view.Revision } };
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key, in clear)).IsTrue();
        _ = await Assert.That(NativeRangeAuthority.Matches(view with { Revision = 11 }, "default", Key, in clear)).IsFalse();
    }

    /// <summary>Checks that atomic proof checks wire anchor and one published descriptor.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task AtomicProofBindsPublishedDescriptor()
    {
        var parent = new RangeRoute(Id(51), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 5);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var view = CreateView() with { Ranges = new RangeCatalogState(7, [parent], metadata) };
        var keys = ReplicaAtomicRemove.ValidateKeys(["omega", "alpha"]);
        var hash = RangePartitioner.Hash("omega");
        var stamp = new NativeRangeStamp(view.ClusterId, parent.Id, 1, Guid.Empty, hash);
        var hint = new ClusterDirectHint(Source.StorageId, 5, 6) { Range = stamp };
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(view, "default", keys, "omega", in hint)).IsTrue();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(view, "default", keys, "alpha", in hint)).IsFalse();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(view, "default", keys, "absent", in hint)).IsFalse();

        var boundary = Math.Max(hash, RangePartitioner.Hash("alpha"));
        var left = new RangeRoute(Id(52), 0, boundary, Source.GroupId, 6);
        var right = new RangeRoute(Id(53), boundary, parent.End, Source.GroupId, 6);
        var split = view with { Ranges = new RangeCatalogState(8, [left, right], metadata) };
        var current = hint with { Epoch = 6, Range = stamp with { RangeId = hash == boundary ? right.Id : left.Id } };
        _ = await Assert.That(NativeRangeAuthority.Matches(split, "default", "omega", in current)).IsTrue();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(split, "default", keys, "omega", in current)).IsFalse();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(split, "default", keys, "omega", in hint)).IsFalse();
    }

    /// <summary>A stale client cannot submit a suffix-only atomic removal during a parent transfer.</summary>
    [Test]
    public async Task AtomicSuffixWaitsForPublication()
    {
        var keys = ReplicaAtomicRemove.ValidateKeys(["alpha", "omega"]);
        var hash = RangePartitioner.Hash("omega");
        var otherHash = RangePartitioner.Hash("alpha");
        var cut = Math.Min(hash, otherHash);
        var sibling = new RangeRoute(Id(60), 0, cut, Source.GroupId, 5);
        var parent = new RangeRoute(Id(61), cut, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 5);
        var change = new RangeChange(Id(62), Id(63), 1, 1, [parent], [parent with { Id = Id(64), Owner = Target.GroupId, Epoch = 6 }])
        {
            Through = HandoffBoundary.FromKey("a", cut == hash ? "omega"u8 : "alpha"u8),
        };
        var reservation = new RangeDecision(change, 8);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var view = CreateView() with { Revision = 12, Ranges = new RangeCatalogState(7, [sibling, parent], metadata) };
        var hint = new ClusterDirectHint(Source.StorageId, 5, 6)
        {
            Range = new NativeRangeStamp(view.ClusterId, parent.Id, 1, Guid.Empty, hash),
        };
        _ = await Assert.That(Allowed(metadata)).IsTrue();
        _ = await Assert.That(Allowed(metadata with { Decisions = [reservation] })).IsFalse();

        var released = reservation with
        {
            Decision = 9,
            DecisionTerm = 3,
            Barrier = new HandoffLogPosition(3, 3),
            Ready = new HandoffLogPosition(4, 3),
            Digest = new string('a', 64),
            Applied = new HandoffLogPosition(5, 3),
            Published = 10,
            PublicationTerm = 3,
            Cleanup = new HandoffLogPosition(6, 3),
            Released = 11,
        };
        var partial = metadata with { Decisions = [released], Overlays = [RangeBatchLedger.Overlay(released)] };
        var published = view with { Ranges = view.Ranges with { Metadata = partial } };
        foreach (var key in keys)
            _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(published, "default", key)).IsEqualTo(Source.StorageId);
        _ = await Assert.That(Allowed(partial)).IsFalse();

        var independent = change with
        {
            Parents = [sibling],
            Successors = [sibling with { Id = Id(65), Owner = Target.GroupId, Epoch = 6 }],
            Through = null,
        };
        _ = await Assert.That(Allowed(metadata with { Decisions = [new RangeDecision(independent, 8)] })).IsTrue();
        var aborted = reservation with { Decision = 9, DecisionTerm = 3, Aborted = true, Released = 10, Cleanup = new HandoffLogPosition(6, 3) };
        _ = await Assert.That(Allowed(metadata with { Decisions = [aborted] })).IsTrue();
        return;

        bool Allowed(RangeCatalogMetadata current)
        {
            return ReplicaAtomicRemove.MatchesNative(
            view with { Ranges = view.Ranges with { Metadata = current } }, "default", keys, "omega", in hint);
        }
    }

    /// <summary>Discovery of a local election cannot authorize a request or forward it to self.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RespRetriesWhenDiscoveryNamesSelf(CancellationToken token)
    {
        var view = CreateView();
        var elected = new LeaderRoute("n1", 7);
        var pending = await CatalogRespRangeAuthority.ResolveRangeAsync(
            [Key],
            "n1",
            () => view,
            new FakeLeaderTable("n1", default),
            (_, _) => Task.FromResult<LeaderRoute?>(elected),
            token);
        _ = await Assert.That(pending).IsNull();

        var ready = await CatalogRespRangeAuthority.ResolveRangeAsync(
            [Key],
            "n1",
            () => view,
            new FakeLeaderTable("n1", elected),
            static (_, _) => throw new InvalidOperationException("Local authority needs no discovery."),
            token);
        _ = await Assert.That(ready!.Value.Destination).IsNull();
        _ = await Assert.That(ready.Value.Hint.Term).IsEqualTo(elected.Term);
    }

    /// <summary>Checks that RESP and native follow the same published tuple and term.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RespAndNativeAgreeOnTupleAndTerm(CancellationToken token)
    {
        const string sibling = "b{moving}";
        var parent = new RangeRoute(Id(81), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 5);
        var overlay = CreateRespOverlay(in parent);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var state = CreateView() with { Ranges = new RangeCatalogState(7, [parent], metadata) };
        var leaders = new FakeLeaderTable("n2", default) { Served = false };
        ulong term = 6;
        var switchOwner = false;

        var initial = (await ResolveAsync(Key))!.Value;
        var other = (await ResolveAsync(sibling))!.Value;
        _ = await Assert.That(initial.Hint.Range!.Hash).IsNotEqualTo(other.Hint.Range!.Hash);
        _ = await Assert.That(initial.Hint.Range.Hash).IsEqualTo(RangePartitioner.Hash(Key));
        _ = await Assert.That((await ResolveAsync(Key, sibling))!.Value.Hint).IsEqualTo(initial.Hint);
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "resp", Key, initial.Hint)).IsTrue();

        switchOwner = true;
        _ = await Assert.That(await ResolveAsync(Key)).IsNull();
        switchOwner = false;
        term++;
        var moved = (await ResolveAsync(Key))!.Value;
        _ = await Assert.That(moved.Destination).IsEqualTo("n4");
        _ = await Assert.That(moved.Hint.Term).IsEqualTo(term);
        _ = await Assert.That(moved.Hint.GroupId).IsEqualTo(CatalogOwnerLocator.ResolveOwner(state, "resp", Key));
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "resp", Key, moved.Hint)).IsTrue();
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "z", Key, moved.Hint)).IsFalse();
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "resp", Key, initial.Hint)).IsFalse();
        _ = await Assert.That(await ResolveAsync(Key, sibling)).IsNull();
        return;

        ValueTask<RespRangeRoute?> ResolveAsync(params string[] keys)
        {
            return CatalogRespRangeAuthority.ResolveRangeAsync(
                keys,
                "n2",
                () => state,
                leaders,
                (placement, _) =>
                {
                    if (switchOwner)
                        state = state with { Revision = state.Revision + 1, Ranges = new RangeCatalogState(8, [parent], metadata with { Overlays = [overlay] }) };
                    return Task.FromResult<LeaderRoute?>(new LeaderRoute(placement.Plan == Target ? "n4" : "n1", term));
                },
                token);
        }
    }

    /// <summary>Checks that RESP uses eligible leader and refuses cross range delete before discovery.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RespRejectsCrossRangeBeforeDiscovery(CancellationToken token)
    {
        var cut = Math.Max(RangePartitioner.Hash(Key), RangePartitioner.Hash("b{moving}"));
        var left = new RangeRoute(Id(91), 0, cut, Source.GroupId, 6);
        var right = new RangeRoute(Id(92), cut, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 6);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var state = CreateView() with { Ranges = new RangeCatalogState(8, [left, right], metadata) };
        var leaders = new FakeLeaderTable("n1", new LeaderRoute("n2", 7));
        var probes = 0;

        var remote = (await ResolveAsync(Key))!.Value;
        _ = await Assert.That(remote.Destination).IsEqualTo("n2");
        _ = await Assert.That(remote.Hint.Term).IsEqualTo(7UL);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            ResolveAsync(Key, "b{moving}").AsTask(), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(error.Error.Detail).IsEqualTo(AtomicSlotContract.CrossSlotDetail);
        _ = await Assert.That(probes).IsEqualTo(0);

        leaders.Refute(Source.StorageId, new LeaderRoute("n2", 7));
        var refreshed = (await ResolveAsync(Key))!.Value;
        _ = await Assert.That(probes).IsEqualTo(1);
        _ = await Assert.That(refreshed.Destination).IsEqualTo("n3");
        _ = await Assert.That(refreshed.Hint.Term).IsEqualTo(8UL);
        return;

        ValueTask<RespRangeRoute?> ResolveAsync(params string[] keys)
        {
            return CatalogRespRangeAuthority.ResolveRangeAsync(
                keys,
                "n1",
                () => state,
                leaders,
                (_, _) =>
                {
                    probes++;
                    return Task.FromResult<LeaderRoute?>(new LeaderRoute("n3", 8));
                },
                token);
        }
    }

    private static RangeCatalogOverlay CreateRespOverlay(in RangeRoute parent)
    {
        return new RangeCatalogOverlay(
            parent.Id,
            parent.Epoch,
            Source.GroupId,
            Target.GroupId,
            Id(82),
            Id(83),
            1,
            1,
            8,
            3,
            4,
            5,
            new string('a', 64),
            "resp",
            Key);
    }

    private static RangeCatalogOverlay Overlay(in RangeRoute route) =>
        new(
            route.Id,
            route.Epoch,
            Source.GroupId,
            Target.GroupId,
            Id(42),
            Id(43),
            1,
            1,
            8,
            3,
            4,
            5,
            new string('a', 64),
            "default",
            Key);

    private static CatalogCheckpoint PublishSuccessor(CatalogCheckpoint view)
    {
        var ranges = view.Ranges!;
        var successor = ranges.Routes[0] with { Id = Id(36), Owner = Target.GroupId, Epoch = 2 };
        return view with
        {
            Revision = view.Revision + 1,
            Ranges = new RangeCatalogState(view.Revision + 1, [successor], ranges.Metadata with { Overlays = [], Decisions = [] }),
        };
    }

    private static ClusterDirectHint Hint(CatalogCheckpoint state, bool moved, ulong term) =>
        new(moved ? Target.StorageId : Source.StorageId, 1, term, moved)
        {
            Range = new NativeRangeStamp(state.ClusterId, Id(31), 1, moved ? Id(33) : Guid.Empty, RangePartitioner.Hash(Key)),
        };

    private static Task<ServerCallException> RefusalAsync(CatalogNativeRangeAuthority authority, in ClusterDirectHint hint, CancellationToken token) =>
        NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            authority.EnsureLocalAsync("default", Key, Target.StorageId, hint, token), TimeSpan.FromSeconds(2), TimeProvider.System, token);

    private static CatalogCheckpoint CreateView()
    {
        var members = new CatalogMembership(Id(20), 2, [Member("n1", 1), Member("n2", 2), Member("n3", 3), Member("n4", 4)]);
        var parent = new RangeRoute(Id(31), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 1);
        var overlay = new RangeCatalogOverlay(
            parent.Id,
            parent.Epoch,
            Source.GroupId,
            Target.GroupId,
            Id(32),
            Id(33),
            1,
            1,
            8,
            3,
            4,
            5,
            new string('a', 64),
            "default",
            Key);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [overlay], []);
        return new CatalogCheckpoint(members.ClusterId, 9, members)
        {
            Groups = new CatalogGroupDirectory([Ready(Source, 3), Ready(Target, 5)], members, 6),
            Ranges = new RangeCatalogState(9, [parent], metadata),
        };
    }

    private static CatalogGroupPlacement Ready(CatalogGroupPlan plan, ulong index) =>
        new(plan, index, new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), index + 1);

    private static CatalogAdmission Member(string name, int index) =>
        new(
            new CatalogNodeIdentity(name, Id(index), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6000"), new Uri($"rediss://{name}.example:7200")),
            index == 4 ? Id(21) : Guid.Empty,
            index == 4 ? 2UL : 1UL);

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
