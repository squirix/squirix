using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;

namespace Squirix.Server.Node.Services;

/// <summary>Local observation only. A window never establishes ownership or authorizes a client operation.</summary>
internal sealed record RangeObservation(
    string Node, Guid Cluster, ulong Revision, ulong MapRevision, RangeDemandWindow Demand, RangeHostResources Resources)
{
    internal RangeStorageEstimate[]? Storage { get; init; }

    internal bool TryStorage(Guid group, Guid? range, TimeProvider clock, out RangeStorageEstimate estimate)
    {
        estimate = default;
        if (Storage == null || !Resources.Complete)
            return false;

        long now = clock.GetTimestamp();
        bool found = false;
        foreach (var item in Storage)
        {
            if (item.Group != group || (range.HasValue && item.Range != range))
                continue;
            if (item.Started > now || clock.GetElapsedTime(item.Started, now) > RangeSamplingPolicy.MaximumAge)
                return false;

            estimate = new RangeStorageEstimate(group, range ?? Guid.Empty, estimate.Entries + item.Entries,
                estimate.ResidentBytes + item.ResidentBytes, estimate.BackedBytes + item.BackedBytes)
            {
                MembershipChanges = Math.Max(estimate.MembershipChanges, item.MembershipChanges),
                Started = found ? Math.Min(item.Started, estimate.Started) : item.Started,
            };
            found = true;
        }

        return found && (estimate.Entries != 0 || estimate.StableMembership);
    }

    internal RangeConfidence Confidence(CatalogCheckpoint? current, Guid group, Guid range, TimeProvider clock, GroupLeaderView live)
    {
        if (!live.Served || !live.HasAuthority || live.LedWithoutAuthority || live.HighestObservedTerm > live.Term ||
            current?.Ranges is not { } ranges || current.ClusterId != Cluster || current.Revision != Revision ||
            ranges.Revision != MapRevision || Demand.Policy != RangeSamplingPolicy.From(ranges.Metadata.Policy) ||
            !Resources.Complete || Resources.WindowTicks < RangeSamplingPolicy.Duration.Ticks ||
            Resources.WindowTicks >= RangeSamplingPolicy.MaximumAge.Ticks || RangeDecisionLedger.Uses(current, group))
            return RangeConfidence.Missing;

        foreach (var route in ranges.Routes)
        {
            if (route.Id != range || route.Owner != group)
                continue;
            foreach (var replica in Resources.Groups)
            {
                if (replica.GroupId != group || !replica.Complete || replica.Term == 0 || replica.Term != live.Term || replica.LeaderId != Node)
                    continue;

                RangeDemand? counter = null;
                foreach (var row in Demand.Rows)
                {
                    if (row.Group == group && row.Range == range)
                    {
                        counter = row;
                        break;
                    }
                }

                return Demand.Confidence(counter, clock, clock.GetTimestamp());
            }
        }

        return RangeConfidence.Missing;
    }
}

/// <summary>Retains one sealed local observation. Discard samples spanning admission, ownership or election changes.</summary>
internal sealed class RangeTelemetryWorker : NodeWorkerBase
{
    private readonly TimeProvider _clock;
    private readonly Func<CatalogCheckpoint?> _catalog;
    private readonly RangeTelemetry _telemetry;
    private readonly Func<CancellationToken, ValueTask<RangeHostResources>> _capture;
    private readonly string _node;
    private RangeObservation? _baseline;
    private readonly Func<CatalogCheckpoint, CancellationToken, ValueTask<RangeStorageEstimate[]?>>? _storage;
    private RangeStorageEstimate[]? _estimates;
    private ulong _storageRevision;

    internal RangeTelemetryWorker(string node, TimeProvider clock, Func<CatalogCheckpoint?> catalog, RangeTelemetry telemetry,
        Func<CancellationToken, ValueTask<RangeHostResources>> capture,
        Func<CatalogCheckpoint, CancellationToken, ValueTask<RangeStorageEstimate[]?>>? storage = null)
    {
        _node = node;
        _clock = clock;
        _catalog = catalog;
        _telemetry = telemetry;
        _capture = capture;
        _storage = storage;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await SampleAsync(stoppingToken).ConfigureAwait(false);
            long start = _clock.GetTimestamp();
            var remaining = RangeSamplingPolicy.Duration;
            while (remaining > TimeSpan.Zero)
            {
                var wait = _estimates == null && _storage != null && remaining > TimeSpan.FromSeconds(1)
                    ? TimeSpan.FromSeconds(1) : remaining;
                await Task.Delay(wait, _clock, stoppingToken).ConfigureAwait(false);
                await MeasureStorageAsync(stoppingToken).ConfigureAwait(false);

                remaining = RangeSamplingPolicy.Duration - _clock.GetElapsedTime(start);
            }
        }
    }

    internal async ValueTask MeasureStorageAsync(CancellationToken token)
    {
        if (_estimates != null || _storage == null || _catalog() is not { Ranges.Revision: > 0 } current)
            return;

        _storageRevision = current.Revision;
        try
        {
            _estimates = await _storage(current, token).ConfigureAwait(false);
        }
        catch (Exception error) when (!token.IsCancellationRequested &&
            error is IOException or ObjectDisposedException or InvalidDataException)
        {
            _estimates = null;
        }
    }

    internal async ValueTask SampleAsync(CancellationToken token)
    {
        var before = _catalog();
        var storage = _estimates;
        _estimates = null;
        var previous = _baseline;
        _baseline = null;
        using var budget = new CancellationTokenSource(RangeSamplingPolicy.Duration, _clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, budget.Token);
        RangeHostResources resources;
        try
        {
            resources = await _capture(linked.Token).ConfigureAwait(false);
            linked.Token.ThrowIfCancellationRequested();
        }
        catch (Exception error) when (!token.IsCancellationRequested &&
            error is OperationCanceledException or IOException or ServerCallException or ObjectDisposedException or TimeoutException)
        {
            _ = _telemetry.Rotate(default);
            _telemetry.Publish(null);
            return;
        }

        var current = _catalog();
        var window = _telemetry.Rotate(current?.Ranges is { } ranges ? RangeSamplingPolicy.From(ranges.Metadata.Policy) : default, current?.Ranges);
        if (current?.Ranges is not { Revision: > 0 } map || current.Revision != before?.Revision || current.ClusterId != before.ClusterId)
        {
            _telemetry.Publish(null);
            return;
        }

        var sample = new RangeObservation(_node, current.ClusterId, current.Revision, map.Revision, window, resources);
        if (storage != null && current.Revision == _storageRevision)
        {
            var local = new HashSet<Guid>();
            foreach (var replica in resources.Groups)
                _ = local.Add(replica.GroupId);
            sample = sample with { Storage = Array.FindAll(storage, item => local.Contains(item.Group)) };
        }
        _baseline = sample;
        bool stable = previous != null && previous.Cluster == sample.Cluster && previous.Revision == sample.Revision &&
            previous.MapRevision == sample.MapRevision && StableLeaders(previous.Resources, resources);
        _telemetry.Publish(stable && window.Complete ? sample : null);
    }

    private static bool StableLeaders(RangeHostResources before, RangeHostResources after)
    {
        if (before.Groups.Length != after.Groups.Length)
            return false;
        foreach (var group in after.Groups)
        {
            if (group.Term == 0 || string.IsNullOrEmpty(group.LeaderId))
                return false;
            bool same = false;
            foreach (var prior in before.Groups)
            {
                if (group.GroupId == prior.GroupId && group.LeaderId == prior.LeaderId && group.Term == prior.Term)
                {
                    same = true;
                    break;
                }
            }

            if (!same)
                return false;
        }

        return true;
    }
}
