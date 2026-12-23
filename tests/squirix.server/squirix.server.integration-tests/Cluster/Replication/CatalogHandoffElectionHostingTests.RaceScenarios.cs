using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    internal static class RaceScenarios
    {
        internal static Task CatalogExitAsync(bool abortFirst, CancellationToken token) =>
            CompetingDecision.VerifyAsync(abortFirst, DecisionFault.CatalogExit, token);

        internal static Task ParticipantExitAsync(bool source, CancellationToken token) =>
            CompetingDecision.VerifyAsync(false, source ? DecisionFault.SourceExit : DecisionFault.TargetExit, token);

        internal static Task ElectionAsync(bool abortFirst, CancellationToken token) => CompetingDecision.VerifyAsync(abortFirst, DecisionFault.Partition, token);

        internal static Task DelayedPublishAsync(int replicas, bool reverse, CancellationToken token) =>
            ParallelSlots.VerifyAsync(replicas, reverse, true, ParallelSchedule.DelayedPublish, token);

        internal static Task CompareRetryAsync(int replicas, CancellationToken token) =>
            ParallelSlots.VerifyAsync(replicas, false, true, ParallelSchedule.CompareRetry, token);

        internal static Task DisplaceAsync(CancellationToken token) => QueuedWrite.VerifyAsync(Scenario.Displace, token);

        internal static Task ApplyAsync(CancellationToken token) => QueuedWrite.VerifyAsync(Scenario.Apply, token);

        internal static Task PromoteAsync(CancellationToken token) => QueuedWrite.VerifyAsync(Scenario.Promote, token);

        internal static Task RevocationAsync(int replicas, CancellationToken token) =>
            ParallelSlots.VerifyAsync(replicas, false, true, ParallelSchedule.RevokedRead, token);

        internal static Task CollectionAsync(int replicas, CancellationToken token) =>
            ParallelSlots.VerifyAsync(replicas, false, true, ParallelSchedule.Collection, token);

        internal static Task OverlapAsync(int replicas, CancellationToken token) =>
            ParallelSlots.VerifyAsync(replicas, false, true, ParallelSchedule.Overlap, token);
    }
}
