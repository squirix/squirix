using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal static class TrafficScenarios
    {
        internal static Task AtomicRetryAsync(int replicas, CancellationToken token) => TransferRunner.RunHandoffAsync(
            default,
            token,
            replicas: replicas,
            probe: static (nodes, _, cancellation) => AtomicRetry.VerifyAtomicRetryAsync(nodes, cancellation));

        internal static Task BatchAuthorityAsync(bool demote, CancellationToken token) => TransferRunner.RunHandoffAsync(
            default,
            token,
            probe: (hosts, _, stopping) => CursorHandoff.QueueBehindFreezeAsync(hosts, demote, stopping));

        internal static Task ElectionBeforeReserveAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return TransferRunner.RunHandoffAsync(
                default,
                token,
                network,
                probe: (nodes, _, stopping) => FullRestart.RangeRestart.VerifyElectionBeforeReserveAsync(nodes, network, stopping));
        }

        internal static Task FrozenIntervalAsync(CancellationToken token, bool elect = false)
        {
            var network = elect ? new ReplicaNetworkFaults() : null;
            return TransferRunner.RunHandoffAsync(
                new ScenarioOptions(FunctionalTransfer: true),
                token,
                network,
                probe: (nodes, control, stopping) => CursorHandoff.IntervalsAsync(nodes, control, network, stopping));
        }

        internal static Task FrozenRangeAsync(CancellationToken token) => TransferRunner.RunHandoffAsync(
            new ScenarioOptions(FunctionalTransfer: true),
            token,
            probe: CursorHandoff.LiveTrafficAsync);

        internal static Task GeometryAsync(int replicas, CancellationToken token) => TransferRunner.RunHandoffAsync(
            new ScenarioOptions(FunctionalTransfer: true),
            token,
            replicas: replicas,
            probe: static (nodes, control, stopping) => GeometryRound.VerifyGeometryAsync(nodes, control, stopping));

        internal static Task GeometryElectionAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return TransferRunner.RunHandoffAsync(
                new ScenarioOptions(FunctionalTransfer: true),
                token,
                network,
                probe: (nodes, control, stopping) => GeometryRound.VerifyGeometryAsync(nodes, control, stopping, network));
        }

        internal static Task LaggingScanAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return TransferRunner.RunHandoffAsync(default, token, network, probe: (nodes, control, stopping) => Traffic.VerifyAsync(nodes, control, stopping, network));
        }

        internal static Task NeighborElectionAsync(CancellationToken token)
        {
            var network = new ReplicaNetworkFaults();
            return TransferRunner.RunHandoffAsync(
                new ScenarioOptions(FunctionalTransfer: true),
                token,
                network,
                probe: (nodes, control, stopping) => Publication.PublishNeighborsAsync(nodes, control, false, stopping, network));
        }

        internal static Task NeighborReceiptsAsync(bool reverse, CancellationToken token) => TransferRunner.RunHandoffAsync(
            new ScenarioOptions(FunctionalTransfer: true),
            token,
            probe: (nodes, control, stopping) => Publication.PublishNeighborsAsync(nodes, control, reverse, stopping));

        internal static Task PartialMoveAsync(int replicas, CancellationToken token) => TransferRunner.RunHandoffAsync(
            default,
            token,
            replicas: replicas,
            probe: static (hosts, control, stopping) => CursorHandoff.QueueBehindFreezeAsync(hosts, true, stopping, control));

        internal static Task PlanAsync(int payloadKiB, int expected, CancellationToken token) => TransferRunner.RunHandoffAsync(
            new ScenarioOptions(FunctionalTransfer: true),
            token,
            probe: (nodes, _, stopping) => Traffic.PlanAsync(nodes, payloadKiB, expected, stopping));

        internal static Task RoundTripAsync(CancellationToken token) => TransferRunner.RunHandoffAsync(
            new ScenarioOptions(FunctionalTransfer: true),
            token,
            probe: static (nodes, control, stopping) => Traffic.VerifyAsync(nodes, control, stopping));

        internal static Task StaleMirrorAsync(CancellationToken token) => TransferRunner.RunHandoffAsync(
            new ScenarioOptions(FunctionalTransfer: true),
            token,
            probe: Publication.RetirementAsync);

        internal static Task WindowRefusalAsync(CancellationToken token) => TransferRunner.RunHandoffAsync(
            default,
            token,
            replicas: 5,
            probe: static (hosts, _, stopping) => WindowRefusal.VerifyAsync(hosts, stopping));
    }
}
