using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    internal static class TrafficScenarios
    {
        internal static Task WindowRefusalAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, replicas: 5, probe: static (hosts, _, stopping) => WindowRefusal.VerifyAsync(hosts, stopping));

        internal static Task FrozenIntervalAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync(new HandoffScenario(FunctionalTransfer: true), token, probe: CursorHandoff.IntervalsAsync);

        internal static Task AtomicRetryAsync(int replicas, CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, replicas: replicas, probe: static (nodes, _, cancellation) => AtomicRetry.VerifyAtomicRetryAsync(nodes, cancellation));

        internal static Task BatchAuthorityAsync(bool demote, CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, probe: (hosts, _, stopping) => CursorHandoff.QueueBehindFreezeAsync(hosts, demote, stopping));

        internal static Task PartialMoveAsync(int replicas, CancellationToken token) =>
            Handoff.RunHandoffAsync(default, token, replicas: replicas, probe: static (hosts, control, stopping) =>
                CursorHandoff.QueueBehindFreezeAsync(hosts, true, stopping, control));

        internal static Task NeighborReceiptsAsync(bool reverse, CancellationToken token) =>
            Handoff.RunHandoffAsync(new HandoffScenario(FunctionalTransfer: true), token, probe: (nodes, control, stopping) => Publication.PublishNeighborsAsync(nodes, control, reverse, stopping));

        internal static Task NeighborElectionAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return Handoff.RunHandoffAsync(
                new HandoffScenario(FunctionalTransfer: true),
                token,
                network,
                probe: (nodes, control, stopping) => Publication.PublishNeighborsAsync(nodes, control, false, stopping, network));
        }

        internal static Task StaleMirrorAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync(new HandoffScenario(FunctionalTransfer: true), token, probe: Publication.RetirementAsync);

        internal static Task FrozenRangeAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync(new HandoffScenario(FunctionalTransfer: true), token, probe: CursorHandoff.LiveTrafficAsync);

        internal static Task GeometryAsync(int replicas, CancellationToken token) =>
            Handoff.RunHandoffAsync(
                new HandoffScenario(FunctionalTransfer: true),
                token,
                replicas: replicas,
                probe: static (nodes, control, stopping) => GeometryRound.VerifyGeometryAsync(nodes, control, stopping));

        internal static Task GeometryElectionAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return Handoff.RunHandoffAsync(
                new HandoffScenario(FunctionalTransfer: true),
                token,
                network,
                probe: (nodes, control, stopping) => GeometryRound.VerifyGeometryAsync(nodes, control, stopping, network));
        }

        internal static Task RoundTripAsync(CancellationToken token) =>
            Handoff.RunHandoffAsync(new HandoffScenario(FunctionalTransfer: true), token, probe: static (nodes, control, stopping) => Traffic.VerifyAsync(nodes, control, stopping));

        internal static Task LaggingScanAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return Handoff.RunHandoffAsync(default, token, network, probe: (nodes, control, stopping) => Traffic.VerifyAsync(nodes, control, stopping, network));
        }

        internal static Task ElectionBeforeReserveAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return Handoff.RunHandoffAsync(default, token, network, probe: (nodes, _, stopping) => FullRestart.RangeRestart.VerifyElectionBeforeReserveAsync(nodes, network, stopping));
        }

        internal static Task PlanAsync(int payloadKiB, int expected, CancellationToken token) =>
            Handoff.RunHandoffAsync(new HandoffScenario(FunctionalTransfer: true), token, probe: (nodes, _, stopping) => Traffic.PlanAsync(nodes, payloadKiB, expected, stopping));
    }
}
