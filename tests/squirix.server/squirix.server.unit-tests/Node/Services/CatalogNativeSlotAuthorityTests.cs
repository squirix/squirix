using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Direct routing when the source does not participate in the destination group.</summary>
public sealed class CatalogNativeSlotAuthorityTests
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
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(view with { Slots = null }, static state => _ = CatalogOwnerLocator.ResolveOwner(state, "default", Key));
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(view with { Groups = null }, static state => _ = CatalogOwnerLocator.ResolveOwner(state, "default", Key));
    }

    /// <summary>Keys in one slot can have different owners only according to the committed handoff cursor.</summary>
    [Test]
    public async Task CommittedIntervalOverridesSlotOwner()
    {
        var view = CreateView();
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "default", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "default", "z{moving}")).IsEqualTo(Source.StorageId);
    }

    /// <summary>Discovery returns an ASK with the target term while the stable map still names the source.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RedirectsCompletedIntervalToRemoteLeader(CancellationToken token)
    {
        var view = CreateView();
        var authority = new CatalogNativeSlotAuthority(
            () => view,
            new FakeLeaderTable("n1", default) { Served = false },
            static (placement, _) => Task.FromResult<LeaderRoute?>(placement.Plan == Target ? new LeaderRoute("n4", 7) : null));
        var error = await RefusalAsync(authority, new ClusterDirectHint(Source.StorageId, 1, 9), token);
        _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ClusterNativeRedirect.Detail));
        var trailer = error.Error.Trailers[0];
        _ = await Assert.That(trailer.Key).IsEqualTo(ClusterNativeRedirect.Trailer);
        var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(trailer.Binary);
        _ = await Assert.That(redirect.Hint).IsEqualTo(new ClusterDirectHint(Target.StorageId, 1, 7, true));
        _ = await Assert.That(redirect.Address).IsEqualTo("https://n4.example:6000/");
        _ = await Assert.That(redirect.Slot).IsEqualTo(uint.CreateChecked(RedisHashSlot.GetSlot(Key)));
    }

    /// <summary>Remote hints never override newer client terms, voter membership or a concurrent cutover.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RejectsUnprovenRemoteRedirects(CancellationToken token)
    {
        var view = CreateView();
        LeaderRoute? observed = null;
        var authority = new CatalogNativeSlotAuthority(
            () => view, new FakeLeaderTable("n1", default) { Served = false }, (_, _) => Task.FromResult(observed));
        var hint = new ClusterDirectHint(Target.StorageId, 1, 7, true);
        _ = await Assert.That((await RefusalAsync(authority, in hint, token)).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
        observed = new LeaderRoute("n1", 8);
        _ = await Assert.That((await RefusalAsync(authority, in hint, token)).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
        observed = new LeaderRoute("n4", 6);
        _ = await Assert.That((await RefusalAsync(authority, in hint, token)).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);

        var pending = new TaskCompletionSource<LeaderRoute?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var resolving = new CatalogNativeSlotAuthority(
            () => view, new FakeLeaderTable("n1", default) { Served = false }, (_, _) => pending.Task);
        var refusal = RefusalAsync(resolving, in hint, token);
        var slot = RedisHashSlot.GetSlot(Key);
        var slots = view.Slots!;
        view = view with { Revision = 10, Slots = slots.Move(slot, slots.Find(slot), Target.GroupId, 10), Transfers = [] };
        pending.SetResult(new LeaderRoute("n4", 8));
        _ = await Assert.That((await refusal).Message).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
    }

    /// <summary>Publication extends only the served prefix and preserves the identity of the pending cleanup.</summary>
    [Test]
    public async Task PublicationStopsAtExclusiveBoundary()
    {
        var prior = CreateView().Transfers[0];
        var upper = HandoffBoundary.FromKey("default", "d{moving}"u8);
        var decision = new CatalogTransferDecision(new(5, 2), new(7, 3), new string('a', 64));
        var batch = new CatalogTransferBatch(10, upper, decision, 11);
        var decided = prior with { Batch = batch };
        var pending = decided with { Batch = batch with { PublishedActivation = new HandoffLogPosition(8, 3), PublicationIndex = 12 } };
        _ = await Assert.That(decided.RoutesToTarget("default", "c{moving}")).IsFalse();
        _ = await Assert.That(pending.RoutesToTarget("default", Key)).IsTrue();
        _ = await Assert.That(pending.RoutesToTarget("default", "b{moving}")).IsTrue();
        _ = await Assert.That(pending.RoutesToTarget("default", "c{moving}")).IsTrue();
        _ = await Assert.That(pending.RoutesToTarget("default", "d{moving}")).IsFalse();
        _ = await Assert.That(pending.RoutesToTarget("default", "e{moving}")).IsFalse();
        _ = await Assert.That(pending.Cursor).IsEqualTo(prior.Cursor);
        var view = CreateView() with { Revision = 12, Transfers = [pending] };
        _ = await Assert.That(CatalogOwnerLocator.CoversSourceEffect(view, prior.Source, 4, "default", Key)).IsFalse();
        _ = await Assert.That(CatalogOwnerLocator.CoversSourceEffect(view, prior.Source, 4, "default", "b{moving}")).IsTrue();
        var final = pending with { Batch = pending.Batch with { Upper = null } };
        _ = await Assert.That(final.RoutesToTarget("default", "e{moving}")).IsTrue();
    }

    private static Task<ServerCallException> RefusalAsync(CatalogNativeSlotAuthority authority, in ClusterDirectHint hint, CancellationToken token) =>
        NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            authority.EnsureLocalAsync("default", Key, Target.StorageId, hint, token), TimeSpan.FromSeconds(2), TimeProvider.System, token);

    /// <summary>Equal hashes use the exact namespace boundary, with the final decision made at the owner.</summary>
    [Test]
    public async Task RedirectRechecksPublishedRangeTuple(CancellationToken token)
    {
        var route = new RangeRoute(Id(41), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 5);
        var overlay = new RangeCatalogOverlay(route.Id, route.Epoch, Source.GroupId, Target.GroupId, Id(42), Id(43),
            1, 1, 8, 3, 4, 5, new string('a', 64), "default", Key);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [overlay], []);
        var view = CreateView() with { Slots = null, Transfers = [], Ranges = new RangeCatalogState(7, [route], metadata) };
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "default", Key)).IsEqualTo(Target.StorageId);
        _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(view, "z", Key)).IsEqualTo(Source.StorageId);

        var fallback = new ClusterDirectHint(Source.StorageId, 5, 6)
        {
            Range = new(view.ClusterId, route.Id, 1, Guid.Empty, RangePartitioner.Hash(Key)),
        };
        bool change = false;
        var authority = new CatalogNativeSlotAuthority(
            () => view,
            new FakeLeaderTable("n1", default) { Served = false },
            (_, _) =>
            {
                if (change)
                    view = view with { Revision = 10, Ranges = view.Ranges! with { Metadata = metadata with { Overlays = [] } } };
                return Task.FromResult<LeaderRoute?>(new LeaderRoute("n4", 7));
            });
        var error = await RefusalAsync(authority, fallback, token);
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
        var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(error.Error.Trailers[0].Binary);
        var hint = redirect.Hint;
        _ = await Assert.That(hint.Range!.Attempt).IsEqualTo(overlay.Attempt);
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key, hint)).IsTrue();
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "z", Key, hint)).IsFalse();
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key,
            hint with { Range = hint.Range with { Configuration = 2 } })).IsFalse();
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key,
            hint with { Range = hint.Range with { Attempt = Id(44) } })).IsFalse();
        change = true;
        var stale = await RefusalAsync(authority, fallback, token);
        _ = await Assert.That(stale.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key, hint)).IsFalse();
        var clear = fallback with { Range = fallback.Range with { ClearRevision = view.Revision } };
        _ = await Assert.That(NativeRangeAuthority.Matches(view, "default", Key, clear)).IsTrue();
        _ = await Assert.That(NativeRangeAuthority.Matches(view with { Revision = 11 }, "default", Key, clear)).IsFalse();
    }

    [Test]
    public async Task AtomicProofChecksWireAnchorAndOnePublishedDescriptor()
    {
        var parent = new RangeRoute(Id(51), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 5);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var view = CreateView() with { Slots = null, Transfers = [], Ranges = new RangeCatalogState(7, [parent], metadata) };
        var keys = ReplicaAtomicRemove.ValidateKeys(["omega", "alpha"], range: true);
        var hash = RangePartitioner.Hash("omega");
        var stamp = new NativeRangeStamp(view.ClusterId, parent.Id, 1, Guid.Empty, hash);
        var hint = new ClusterDirectHint(Source.StorageId, 5, 6) { Range = stamp };
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(view, "default", keys, "omega", hint)).IsTrue();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(view, "default", keys, "alpha", hint)).IsFalse();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(view, "default", keys, "absent", hint)).IsFalse();

        var boundary = Math.Max(hash, RangePartitioner.Hash("alpha"));
        var left = new RangeRoute(Id(52), 0, boundary, Source.GroupId, 6);
        var right = new RangeRoute(Id(53), boundary, parent.End, Source.GroupId, 6);
        var split = view with { Ranges = new RangeCatalogState(8, [left, right], metadata) };
        var current = hint with { Epoch = 6, Range = stamp with { RangeId = hash == boundary ? right.Id : left.Id } };
        _ = await Assert.That(NativeRangeAuthority.Matches(split, "default", "omega", current)).IsTrue();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(split, "default", keys, "omega", current)).IsFalse();
        _ = await Assert.That(ReplicaAtomicRemove.MatchesNative(split, "default", keys, "omega", hint)).IsFalse();
    }

    /// <summary>A stale client cannot submit a suffix-only atomic removal during a parent transfer.</summary>
    [Test]
    public async Task AtomicSuffixRefusedFromReservationUntilFinalPublication()
    {
        var keys = ReplicaAtomicRemove.ValidateKeys(["alpha", "omega"], range: true);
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
        var view = CreateView() with { Revision = 12, Slots = null, Transfers = [], Ranges = new RangeCatalogState(7, [sibling, parent], metadata) };
        var hint = new ClusterDirectHint(Source.StorageId, 5, 6)
        {
            Range = new(view.ClusterId, parent.Id, 1, Guid.Empty, hash),
        };
        _ = await Assert.That(Allowed(metadata)).IsTrue();
        _ = await Assert.That(Allowed(metadata with { Decisions = [reservation] })).IsFalse();

        var released = reservation with
        {
            Decision = 9, DecisionTerm = 3, Barrier = new HandoffLogPosition(3, 3), Ready = new HandoffLogPosition(4, 3),
            Digest = new string('a', 64), Applied = new HandoffLogPosition(5, 3), Published = 10, PublicationTerm = 3,
            Cleanup = new HandoffLogPosition(6, 3), Released = 11,
        };
        var partial = metadata with { Decisions = [released], Overlays = [RangeBatchLedger.Overlay(released)] };
        var published = view with { Ranges = view.Ranges! with { Metadata = partial } };
        foreach (var key in keys)
            _ = await Assert.That(CatalogOwnerLocator.ResolveOwner(published, "default", key)).IsEqualTo(Source.StorageId);
        _ = await Assert.That(Allowed(partial)).IsFalse();

        var independent = change with
        {
            Parents = [sibling], Successors = [sibling with { Id = Id(65), Owner = Target.GroupId, Epoch = 6 }], Through = null,
        };
        _ = await Assert.That(Allowed(metadata with { Decisions = [new RangeDecision(independent, 8)] })).IsTrue();
        var aborted = reservation with { Decision = 9, DecisionTerm = 3, Aborted = true, Released = 10, Cleanup = new HandoffLogPosition(6, 3) };
        _ = await Assert.That(Allowed(metadata with { Decisions = [aborted] })).IsTrue();

        bool Allowed(RangeCatalogMetadata current) => ReplicaAtomicRemove.MatchesNative(
            view with { Ranges = view.Ranges! with { Metadata = current } }, "default", keys, "omega", hint);
    }

    [Test]
    public async Task RespAndNativeFollowTheSamePublishedTupleAndTerm(CancellationToken token)
    {
        const string sibling = "b{moving}";
        var parent = new RangeRoute(Id(81), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 5);
        var overlay = new RangeCatalogOverlay(parent.Id, parent.Epoch, Source.GroupId, Target.GroupId, Id(82), Id(83),
            1, 1, 8, 3, 4, 5, new string('a', 64), "resp", Key);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var state = CreateView() with { Slots = null, Transfers = [], Ranges = new RangeCatalogState(7, [parent], metadata) };
        var leaders = new FakeLeaderTable("n1", default) { Served = false };
        ulong term = 6;
        bool switchOwner = false;
        ValueTask<RespRangeRoute?> Resolve(params string[] keys) => CatalogRespSlotAuthority.ResolveRangeAsync(
            keys, () => state, leaders, (placement, _) =>
            {
                if (switchOwner)
                    state = state with { Revision = state.Revision + 1, Ranges = new RangeCatalogState(8, [parent], metadata with { Overlays = [overlay] }) };
                return Task.FromResult<LeaderRoute?>(new LeaderRoute(placement.Plan == Target ? "n4" : "n1", term));
            }, token);

        var initial = (await Resolve(Key))!.Value;
        var other = (await Resolve(sibling))!.Value;
        _ = await Assert.That(initial.Hint.Range!.Hash).IsNotEqualTo(other.Hint.Range!.Hash);
        _ = await Assert.That(initial.Hint.Range.Hash).IsEqualTo(RangePartitioner.Hash(Key));
        _ = await Assert.That((await Resolve(Key, sibling))!.Value.Hint).IsEqualTo(initial.Hint);
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "resp", Key, initial.Hint)).IsTrue();

        switchOwner = true;
        _ = await Assert.That(await Resolve(Key)).IsNull();
        switchOwner = false;
        term++;
        var moved = (await Resolve(Key))!.Value;
        _ = await Assert.That(moved.Destination).IsEqualTo("n4");
        _ = await Assert.That(moved.Hint.Term).IsEqualTo(term);
        _ = await Assert.That(moved.Hint.GroupId).IsEqualTo(CatalogOwnerLocator.ResolveOwner(state, "resp", Key));
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "resp", Key, moved.Hint)).IsTrue();
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "z", Key, moved.Hint)).IsFalse();
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "resp", Key, initial.Hint)).IsFalse();
        _ = await Assert.That(await Resolve(Key, sibling)).IsNull();
    }

    [Test]
    public async Task RespUsesEligibleLeaderAndRefusesCrossRangeDeleteBeforeDiscovery(CancellationToken token)
    {
        var cut = Math.Max(RangePartitioner.Hash(Key), RangePartitioner.Hash("b{moving}"));
        var left = new RangeRoute(Id(91), 0, cut, Source.GroupId, 6);
        var right = new RangeRoute(Id(92), cut, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 6);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var state = CreateView() with { Slots = null, Transfers = [], Ranges = new RangeCatalogState(8, [left, right], metadata) };
        var leaders = new FakeLeaderTable("n1", new LeaderRoute("n2", 7));
        int probes = 0;
        ValueTask<RespRangeRoute?> Resolve(params string[] keys) => CatalogRespSlotAuthority.ResolveRangeAsync(
            keys, () => state, leaders, (_, _) =>
            {
                probes++;
                return Task.FromResult<LeaderRoute?>(new LeaderRoute("n3", 8));
            }, token);

        var remote = (await Resolve(Key))!.Value;
        _ = await Assert.That(remote.Destination).IsEqualTo("n2");
        _ = await Assert.That(remote.Hint.Term).IsEqualTo(7UL);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            Resolve(Key, "b{moving}").AsTask(), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(error.Error.Detail).IsEqualTo(AtomicSlotContract.CrossSlotDetail);
        _ = await Assert.That(probes).IsEqualTo(0);

        leaders.Refute(Source.StorageId, new LeaderRoute("n2", 7));
        var refreshed = (await Resolve(Key))!.Value;
        _ = await Assert.That(probes).IsEqualTo(1);
        _ = await Assert.That(refreshed.Destination).IsEqualTo("n3");
        _ = await Assert.That(refreshed.Hint.Term).IsEqualTo(8UL);
    }

    private static CatalogCheckpoint CreateView()
    {
        var members = new CatalogMembership(Id(20), 2, [Member("n1", 1), Member("n2", 2), Member("n3", 3), Member("n4", 4)]);
        var slots = new CatalogSlotMap(7, [new CatalogSlotRange(0, RedisHashSlot.Count, Source.GroupId, 1)]);
        var cursor = HandoffBoundary.FromKey("default", "b{moving}"u8);
        return new CatalogCheckpoint(members.ClusterId, 9, slots, members)
        {
            Groups = new CatalogGroupDirectory([Ready(Source, 3), Ready(Target, 5)], members, 6),
            Transfers = [new CatalogTransferClaim(RedisHashSlot.GetSlot(Key), Source.GroupId, Target.GroupId, 1, 8, cursor, 9)],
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
