using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    internal static class Geometry
    {
        internal static RangeServingPrefix ApplyGeometry(RangeParticipant owner, RangeGeometryRecord item, bool recovering = false)
        {
            Volatile.Write(ref owner._applying, true);
            RequireGeometry(owner, item);
            var next = NextGeometry(owner, owner._current ?? ThrowHelper.Throw<RangeServingPrefix>(new ReplicaUnseededException("Missing geometry prefix.")), item);
            Volatile.Write(ref owner._current, next);
            if (!recovering)
                Volatile.Write(ref owner._applying, false);
            return next;
        }

        internal static bool AuthorizesGeometry(RangeParticipant owner, RangeGeometryRecord item)
        {
            var current = Volatile.Read(ref owner._current);
            if (current == null || Volatile.Read(ref owner._applying) || item.Group != owner._group || item.Cluster != owner._cluster ||
                GeometryProof(owner._catalog(), item) is not { Released: 0 } proof || !MatchesGeometry(proof, item) ||
                (item.Step == RangeGeometryStep.Fence && proof.Decision != 0) || (item.Step == RangeGeometryStep.Apply && proof.Published != 0))
                return false;
            try
            {
                _ = NextGeometry(owner, current, item);
                return true;
            }
            catch (InvalidDataException)
            {
                return false;
            }
        }

        internal static RangeDecision? GeometryProof(CatalogCheckpoint? state, RangeGeometryRecord item)
        {
            if (state?.Ranges == null || state.ClusterId != item.Cluster)
                return null;
            foreach (var proof in state.Ranges.Metadata.Decisions)
            {
                if (proof.Reservation == item.Reservation && proof.Change.SameAs(item.Change))
                    return proof;
            }

            return null;
        }

        internal static bool MatchesGeometry(RangeDecision proof, RangeGeometryRecord item)
        {
            // A fence may commit before the owner sees an abort. Only an abort entry may reopen it.
            return item.Step switch
            {
                _ when proof.Reservation != item.Reservation || !proof.Change.SameAs(item.Change) => false,
                RangeGeometryStep.Abort => proof.Aborted && item.Decision == new HandoffLogPosition(proof.Decision, proof.DecisionTerm) &&
                                           (proof.Cleanup == null || proof.Cleanup == item.Position),
                _ when proof.Aborted || proof.Decision == 0 => item.Step == RangeGeometryStep.Fence && proof.Cleanup?.Follows(item.Position) != false,
                _ => proof.Barrier == item.Barrier && string.Equals(proof.Digest, item.FenceDigest(), StringComparison.Ordinal) &&
                     (item.Step == RangeGeometryStep.Fence || MatchesDecision(proof, item)),
            };
        }

        internal static void RequireGeometry(RangeParticipant owner, RangeGeometryRecord item)
        {
            if (item.Group != owner._group || item.Cluster != owner._cluster)
                throw new InvalidDataException("Foreign geometry record.");
            var proof = GeometryProof(owner._catalog(), item);
            if (proof == null || proof.Decision < item.Decision.Index || proof.Published < item.Publication.Index)
                throw new ReplicaUnseededException("Waiting for the catalog geometry proof.");
            if (!MatchesGeometry(proof, item))
                throw new InvalidDataException("Geometry record contradicts its committed catalog decision.");
        }

        private static RangeGroupImage ApplyOwnership(RangeGroupImage image, RangeChange change)
        {
            var owned = new List<RangeRoute>(image.Owned);
            foreach (var parent in change.Parents)
                _ = owned.Remove(parent);
            owned.AddRange(change.Successors.AsSpan());
            owned.Sort(static (a, b) => a.Start.CompareTo(b.Start));

            // Grant pools stay with this group. Charges, imports and receipts keep their original
            // key and identity. Splitting a floor duplicates its threshold, never its outcomes.
            image = image with { Owned = [.. owned] };
            if (change.Successors.Length == 2)
            {
                var floors = new List<RangeRejectionFloor>();
                var cut = change.Successors[0].End;
                foreach (var floor in image.Floors)
                {
                    if (floor.Start < cut && cut < floor.End)
                    {
                        floors.Add(floor with { End = cut });
                        floors.Add(floor with { Start = checked((ulong)cut) });
                    }
                    else
                    {
                        floors.Add(floor);
                    }
                }

                image = image with { Floors = [.. floors] };
            }

            return image;
        }

        private static bool MatchesDecision(RangeDecision proof, RangeGeometryRecord item) => item.Decision == new HandoffLogPosition(proof.Decision, proof.DecisionTerm) &&
                                                                                              (item.Step == RangeGeometryStep.Apply
                                                                                                  ? proof.Applied == null || proof.Applied == item.Position
                                                                                                  : item.Step == RangeGeometryStep.Release && proof.Published != 0 &&
                                                                                                    item.Publication == new HandoffLogPosition(
                                                                                                        proof.Published,
                                                                                                        proof.PublicationTerm) &&
                                                                                                    (proof.Cleanup == null || proof.Cleanup == item.Position));

        private static RangeServingPrefix NextGeometry(RangeParticipant owner, RangeServingPrefix current, RangeGeometryRecord item)
        {
            var image = RangeImageOwnership.WithInitial(current.Image, owner._catalog());
            var change = item.Change;
            if (image.Configuration != change.SourceConfiguration || image.Applied.Index + 1 != item.Position.Index)
                throw new InvalidDataException("A geometry operation requires the next applied owner position.");

            var encoded = item.Encode();
            var replay = current.ForkReplay();
            replay.AppendGeometry(item, item.Position);
            foreach (var route in item.Step == RangeGeometryStep.Release ? change.Successors : change.Parents)
            {
                if (!image.Owned.AsSpan().Contains(route) || !RangeRejectionFloor.Covers(image.Floors, route.Start, route.End))
                    throw new InvalidDataException("A geometry operation requires exact ownership and retry coverage.");
            }

            if (item.Step == RangeGeometryStep.Apply)
                image = ApplyOwnership(image, change);

            return new RangeServingPrefix(image with { Applied = item.Position, History = [.. image.History, encoded] }, replay);
        }
    }
}
