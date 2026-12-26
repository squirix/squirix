using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    private sealed partial class Group
    {
        internal void Attach(ElectionProjection projection, Dictionary<Guid, ulong> terms)
        {
            terms.Add(GroupId, Term);
            Projection = projection;
        }
    }

    private sealed class ElectionProjection
    {
        private readonly List<GeometrySpan> _initial = [];
        private readonly FrozenDictionary<Guid, ulong> _initialTerms;
        private readonly Dictionary<Guid, RangeChange> _changes = [];
        private readonly List<RangeGeometryEvent> _events = [];

        internal ElectionProjection(CatalogCheckpoint state, params Group[] groups)
        {
            var terms = new Dictionary<Guid, ulong>();
            foreach (var group in groups)
                group.Attach(this, terms);
            _initialTerms = terms.ToFrozenDictionary();

            foreach (var route in state.Ranges!.Routes)
                _initial.Add(Span(route));

            // The model starts with owners only. Other ready groups come from the checkpoint.
            foreach (var placement in state.Groups!.Placements)
            {
                var id = placement.Plan.GroupId;
                if (HasOwner(id))
                    continue;

                _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Create, id, 1, CatalogTerm: 1, CatalogIndex: placement.DeclaringRevision));
                _events.Add(new RangeGeometryEvent(
                    _events.Count + 1,
                    GeometryStep.Ready,
                    id,
                    1,
                    Recoverable: placement.Proof != null,
                    CatalogTerm: 1,
                    CatalogIndex: placement.ReadyRevision));
            }
        }

        internal void PolicyApplied(in RangeCatalogPolicy policy, ulong term) =>
            _events.Add(new RangeGeometryEvent(
                _events.Count + 1,
                policy.Paused || policy.ObserveOnly ? GeometryStep.Pause : GeometryStep.Resume,
                RangeGeometryTrace.Catalog,
                1,
                Term: RelativeTerm(Metadata, term),
                Applied: policy.Revision));

        internal void CatalogApplied(CatalogCheckpoint state, ulong term)
        {
            var index = state.Revision;
            foreach (var decision in state.Ranges!.Metadata.Decisions)
            {
                GeometryStep step;
                if (decision.Reservation == index)
                {
                    step = GeometryStep.Reserve;
                    _changes.Add(decision.Change.Attempt, decision.Change);
                }
                else if (decision.Decision == index)
                {
                    step = decision.Aborted ? GeometryStep.Abort : GeometryStep.Decide;
                }
                else if (decision.Published == index)
                {
                    step = GeometryStep.Publish;
                }
                else if (decision.Released == index)
                {
                    step = GeometryStep.Finish;
                }
                else
                {
                    continue;
                }

                if (!_changes[decision.Change.Attempt].SameAs(decision.Change))
                    throw new InvalidDataException("The catalog changed a reserved interval.");
                _events.Add(new RangeGeometryEvent(
                    _events.Count + 1,
                    step,
                    RangeGeometryTrace.Catalog,
                    1,
                    Plan(decision.Change),
                    Term: RelativeTerm(Metadata, term),
                    Applied: index));
                return;
            }

            throw new InvalidDataException("No decision at the applied catalog revision.");
        }

        internal void Applied(RangeTransferRecord record, bool pinned)
        {
            var change = _changes[record.Identity.Attempt];
            if (RangeHandoffProof.Identity(Cluster, change) != record.Identity)
                throw new InvalidDataException("The participant applied a different reservation.");

            // Chunks and target-local publication/invalidation are not ownership transitions.
            GeometryStep? step = record.Step switch
            {
                RangeTransferStep.Freeze => GeometryStep.Fence,
                RangeTransferStep.Seal => GeometryStep.Seal,
                RangeTransferStep.Activate => GeometryStep.Activate,
                RangeTransferStep.Retire => GeometryStep.Release,
                RangeTransferStep.ReleaseFence => GeometryStep.Unfreeze,
                RangeTransferStep.Chunk or RangeTransferStep.Publish or RangeTransferStep.Abort => null,
                _ => throw new InvalidDataException("Unrecognized participant step."),
            };
            if (step != null)
            {
                var configuration = record.Group == record.Identity.Target ? change.TargetConfiguration : change.SourceConfiguration;
                _events.Add(new RangeGeometryEvent(
                    _events.Count + 1,
                    step.Value,
                    record.Group,
                    configuration,
                    Plan(change),
                    Term: RelativeTerm(record.Group, record.Position.Term),
                    Applied: record.Position.Index,
                    Recoverable: pinned));
            }
        }

        internal void Isolated(Guid id) =>
            _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Crash, ModelGroup(id), 1));

        internal void Recovered(Guid id, ulong term, ulong index, bool authorized) =>
            _events.Add(new RangeGeometryEvent(
                _events.Count + 1,
                GeometryStep.Recover,
                ModelGroup(id),
                1,
                Term: RelativeTerm(id, term),
                Applied: index,
                Recoverable: authorized));

        internal async Task VerifyAsync(int count, bool drained)
        {
            const string fault = "leader-replaced";
            var expected = new RangeTraceManifest(Cluster, Fixture.Id(200 + count), "range-election", count, fault);
            var frames = _events.ConvertAll(e => new RangeTraceFrame<RangeGeometryEvent>(
                1,
                Cluster,
                expected.Run,
                expected.Revision,
                Convert.ToInt32(e.Sequence),
                e.Plan?.Attempt ?? Guid.Empty,
                e.Group.ToString("N"),
                e.Step == GeometryStep.Recover ? fault : null,
                e));
            _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(_initial).Observe)).IsNull();
            _ = await Assert.That(RangeGeometryTrace.Replay(_initial, _events, count, drained)).IsTrue();

            var at = frames.FindIndex(static frame => frame.Event.Step == GeometryStep.Recover);
            frames[at] = frames[at] with { Event = frames[at].Event with { Recoverable = false } };
            _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(_initial).Observe)?.Position).IsEqualTo(Convert.ToInt64(at) + 1);
        }

        private static Guid ModelGroup(Guid id) => id == Metadata ? RangeGeometryTrace.Catalog : id;

        private static GeometrySpan Span(RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        private static GeometryPlan Plan(RangeChange change) => new(
            change.Attempt,
            GeometryAction.Move,
            Span(change.Parents[0]),
            null,
            Span(change.Successors[0]),
            null,
            change.SourceConfiguration,
            change.TargetConfiguration);

        private bool HasOwner(Guid id)
        {
            foreach (var span in CollectionsMarshal.AsSpan(_initial))
            {
                if (span.Owner == id)
                    return true;
            }

            return false;
        }

        private ulong RelativeTerm(Guid id, ulong term) => checked(term - _initialTerms[id] + 1);
    }
}
