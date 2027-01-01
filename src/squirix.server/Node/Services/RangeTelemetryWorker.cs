using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;

namespace Squirix.Server.Node.Services;

/// <summary>Retains one sealed local observation. Discard samples spanning admission, ownership or election changes.</summary>
internal sealed class RangeTelemetryWorker : NodeWorkerBase
{
    private readonly Func<CancellationToken, ValueTask<RangeHostResources>> _capture;
    private readonly Func<CatalogCheckpoint?> _catalog;
    private readonly TimeProvider _clock;
    private readonly string _node;
    private readonly Func<CatalogCheckpoint, CancellationToken, ValueTask<RangeStorageEstimate[]?>>? _storage;
    private readonly RangeTelemetry _telemetry;
    private RangeObservation? _baseline;
    private RangeStorageEstimate[]? _estimates;
    private ulong _storageRevision;

    internal RangeTelemetryWorker(
        string node,
        TimeProvider clock,
        Func<CatalogCheckpoint?> catalog,
        RangeTelemetry telemetry,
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

    internal async ValueTask MeasureStorageAsync(CancellationToken token)
    {
        if (_estimates != null || _storage == null || _catalog() is not { Ranges.Revision: > 0 } current)
            return;

        _storageRevision = current.Revision;
        try
        {
            _estimates = await _storage(current, token).ConfigureAwait(false);
        }
        catch (Exception error) when (!token.IsCancellationRequested && error is IOException or ObjectDisposedException or InvalidDataException)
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

        var sample = new RangeObservation(_node, current.ClusterId, current.Revision, map.Revision, window, resources)
        {
            Storage = storage != null && current.Revision == _storageRevision ? LocalStorage(storage, resources) : null,
        };
        _baseline = sample;
        var stable = previous != null && previous.Cluster == sample.Cluster && previous.Revision == sample.Revision && previous.MapRevision == sample.MapRevision &&
                     StableLeaders(previous.Resources, resources);
        _telemetry.Publish(stable && window.Complete ? sample : null);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await SampleAsync(stoppingToken).ConfigureAwait(false);
            var start = _clock.GetTimestamp();
            var remaining = RangeSamplingPolicy.Duration;
            while (remaining > TimeSpan.Zero)
            {
                var wait = _estimates == null && _storage != null && remaining > TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : remaining;
                await Task.Delay(wait, _clock, stoppingToken).ConfigureAwait(false);
                await MeasureStorageAsync(stoppingToken).ConfigureAwait(false);

                remaining = RangeSamplingPolicy.Duration - _clock.GetElapsedTime(start);
            }
        }
    }

    private static RangeStorageEstimate[] LocalStorage(RangeStorageEstimate[] storage, RangeHostResources resources)
    {
        var local = new HashSet<Guid>();
        foreach (var replica in resources.Groups)
            _ = local.Add(replica.GroupId);

        var count = 0;
        foreach (var item in storage)
        {
            if (local.Contains(item.Group))
                count++;
        }

        if (count == 0)
            return [];

        var localStorage = new RangeStorageEstimate[count];
        var index = 0;
        foreach (var item in storage)
        {
            if (local.Contains(item.Group))
                localStorage[index++] = item;
        }

        return localStorage;
    }

    private static bool StableLeaders(RangeHostResources before, RangeHostResources after)
    {
        if (before.Groups.Length != after.Groups.Length)
            return false;
        foreach (var group in after.Groups)
        {
            if (group.Term == 0 || string.IsNullOrEmpty(group.LeaderId))
                return false;
            var same = false;
            foreach (var prior in before.Groups)
            {
                if (group.GroupId == prior.GroupId && string.Equals(group.LeaderId, prior.LeaderId, StringComparison.Ordinal) && group.Term == prior.Term)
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
