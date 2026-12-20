using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>One metadata tenure. A timeout ends elective requests, never the obligation to observe a leader.</summary>
internal sealed class RangeLeadershipDriver
{
    private static readonly TimeSpan ElectionBudget = TimeSpan.FromSeconds(30);
    private readonly TimeProvider _clock;
    private Guid _attempt;
    private long _started;
    private long? _lastRequest;

    internal RangeLeadershipDriver(TimeProvider clock)
    {
        _clock = clock;
    }

    internal readonly record struct Observation(string Node, ulong Term, ulong Configuration);

    internal static bool Authorize(CatalogCheckpoint? state, string group, string source, string target, ulong term, Guid id) =>
        state?.Ranges is { } ranges &&
        ranges.Metadata.Placement.Pending is { Kind: RangePlacementKind.Leader } plan &&
        plan.Id == id && plan.Group.ToString("N") == group && plan.LeaderTerm == term &&
        plan.SourceNode == source && plan.Target == target && plan.MapRevision == ranges.Revision &&
        ranges.Metadata.Policy is { Paused: false, ObserveOnly: false, Execution.Leader: true } policy &&
        plan.PolicyRevision == policy.Revision &&
        state.Groups?.FindPlacement(plan.Group) is { } placement && placement.Learner is not { Promotion: null } &&
        (placement.Learner == null || placement.Learner.PromotionRevision < ranges.Metadata.Placement.AcceptedAt) &&
        placement.EffectiveVoters.AsSpan().Contains(source) && placement.EffectiveVoters.AsSpan().Contains(target) &&
        !RangeDecisionLedger.Uses(state, plan.Group) && !RangeGroupLifecycle.IsDraining(state, plan.Group) &&
        !RangeGroupLifecycle.IsRetired(state, plan.Group);

    internal async Task<CatalogLogCommand?> NextAsync(CatalogCheckpoint state, RangePlacementIntent intent,
        Func<CatalogCheckpoint, RangePlacementIntent, bool, CancellationToken, Task<Observation?>> probe, CancellationToken token)
    {
        if (intent.Kind != RangePlacementKind.Leader || state.Ranges?.Metadata.Placement.Pending != intent)
            return null;

        if (_attempt != intent.Id)
        {
            _attempt = intent.Id;
            _started = _clock.GetTimestamp();
            _lastRequest = null;
        }

        bool enabled = Authorize(state, intent.Group.ToString("N"), intent.SourceNode, intent.Target, intent.LeaderTerm, intent.Id);
        bool expired = _clock.GetElapsedTime(_started) >= ElectionBudget;
        bool request = enabled && !expired &&
            (_lastRequest == null || _clock.GetElapsedTime(_lastRequest.Value) >= TimeSpan.FromSeconds(1));
        if (request)
            _lastRequest = _clock.GetTimestamp();
        var observed = await probe(state, intent, request, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        if (observed is not { } actual || actual.Term < intent.LeaderTerm)
            return null;

        RangeLeadershipResult result;
        if (actual.Term > intent.LeaderTerm)
            result = actual.Node == intent.Target ? RangeLeadershipResult.Elected : RangeLeadershipResult.DifferentWinner;
        else if (!enabled)
            result = RangeLeadershipResult.Withdrawn;
        else if (expired)
            result = RangeLeadershipResult.TimedOut;
        else
            return null;

        var outcome = new RangeLeadershipOutcome(result, actual.Node, actual.Term, actual.Configuration);
        if (!outcome.Current(state, intent))
            return null;

        return new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0,
            CatalogOperation.PlacementIntent, null, null, null,
            Intent: new RangePlacementIntentCommand(state.Revision, intent, Complete: true, Leadership: outcome));
    }
}
