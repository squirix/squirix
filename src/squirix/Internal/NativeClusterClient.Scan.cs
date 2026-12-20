using System;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Observability;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Transport;
using Squirix.Transport.Wire;

namespace Squirix.Internal;

internal sealed partial class NativeClusterClient
{
    internal KeyScan Scans => new(this);

    internal sealed class KeyScan
    {
        private readonly NativeClusterClient _client;

        internal KeyScan(NativeClusterClient client)
        {
            _client = client;
        }

        internal async Task<CacheScanPage> ReadAsync(string cacheName, int limit, string? cursor, CancellationToken token)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, ClusterScanContract.MaximumPageSize);
            var previous = ValidateCursor(cacheName, cursor);

            var budget = BeginBudget();
            var view = await PrepareAsync(cacheName, previous, budget, token).ConfigureAwait(false);
            var revision = view.Revision;

            var groups = view.ServingGroups();
            var group = previous?.Group ?? 0;
            if (group >= groups.Length)
                throw new ArgumentException("Invalid cluster scan cursor group.", nameof(cursor));

            var keys = ImmutableArray.CreateBuilder<string>(limit);
            var after = previous?.AfterKey ?? string.Empty;
            while (group < groups.Length && keys.Count < limit)
            {
                var page = await ScanGroupAsync(view, groups[group], cacheName, after, limit - keys.Count, budget, token).ConfigureAwait(false);
                if (!IsValidPage(page, view, groups[group], after, limit - keys.Count))
                    throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DataLoss, "Invalid cluster scan response."));

                keys.AddRange(page.Keys);
                if (page.More)
                {
                    after = page.AfterKey;
                    break;
                }

                group++;
                after = string.Empty;
            }

            _ = await FenceScanAsync(view, cacheName, revision, budget, token).ConfigureAwait(false);
            var next = group < groups.Length ? new NativeScanCursor(view.Cluster, revision, cacheName, group, after).Encode() : null;
            return new CacheScanPage(keys.ToImmutable(), next);
        }

        internal async Task<ImmutableArray<CacheClearGroupResult>> ClearAsync(string cacheName, CancellationToken token)
        {
            var view = await PrepareAsync(cacheName, null, BeginBudget(), token).ConfigureAwait(false);
            var groups = view.ServingGroups();
            var results = new Task<CacheClearGroupResult>[groups.Length];
            for (var i = 0; i < groups.Length; i++)
                results[i] = ClearGroupAsync(view, groups[i], cacheName, token);

            return [.. await Task.WhenAll(results).ConfigureAwait(false)];
        }

        private static NativeScanCursor? ValidateCursor(string cacheName, string? cursor)
        {
            if (cursor == null)
                return null;

            var position = NativeScanCursor.Parse(cursor);
            return string.Equals(position.CacheName, cacheName, StringComparison.Ordinal)
                ? position
                : throw new ArgumentException("The cluster scan cursor belongs to another cache.", nameof(cursor));
        }

        private static bool IsValidPage(ClusterScanResponse page, NativeClusterTopology view, string group, string after, int limit)
        {
            if (page.Revision != view.Revision)
                throw ChangedScanRevision();

            if (page.Keys.Count > limit || (page.More && string.CompareOrdinal(page.AfterKey, after) <= 0) ||
                (page.AfterKey.Length != 0 && !Core.KeyInputValidator.TryValidate(page.AfterKey, out _)))
                return false;

            var previous = after;
            foreach (var key in CollectionsMarshal.AsSpan(page.Keys))
            {
                if (!Core.KeyInputValidator.TryValidate(key, out _) || string.CompareOrdinal(key, previous) <= 0 || string.CompareOrdinal(key, page.AfterKey) > 0 ||
                    !view.MayServe(key, group))
                    return false;

                previous = key;
            }

            return true;
        }

        private static SquirixTransportException ChangedScanRevision() =>
            new(new CallStatus(CacheTransportStatusCode.FailedPrecondition, ClusterScanContract.RevisionChangedDetail));

        private static Uri NoScanLeader() => throw NoRoute();

        private DeadlineBudget BeginBudget()
        {
            var clock = _client._fallback.Clock;
            return DeadlineBudget.Start((clock.GetUtcNow() + CallPolicyDefaults.OperationDeadline).UtcDateTime, clock);
        }

        private async ValueTask<NativeClusterTopology> PrepareAsync(string cacheName, NativeScanCursor? previous, DeadlineBudget budget, CancellationToken token)
        {
            var view = Volatile.Read(ref _client._view) ?? await _client.RefreshAsync(null, budget, token).ConfigureAwait(false);
            if (previous is { } prior && prior.Cluster != view.Cluster)
                throw ChangedScanRevision();

            var revision = await FenceScanAsync(view, cacheName, previous?.Revision ?? 0, budget, token).ConfigureAwait(false);
            if (revision != view.Revision)
                view = await _client.RefreshAsync(view, budget, token, minimumRevision: revision).ConfigureAwait(false);

            return revision == view.Revision ? view : throw NoRoute();
        }

        private Task<CacheClearGroupResult> ClearGroupAsync(NativeClusterTopology view, string group, string cacheName, CancellationToken token) =>
            RemoteClearGroup.RunAsync(
                group,
                (Scan: this, View: view, Group: group, Name: cacheName),
                static (state, after, stopping) => state.Scan.ReadClearPageAsync(state.View, state.Group, state.Name, after, stopping),
                static (state, key, stopping) => state.Scan.RemoveFromGroupAsync(state.View, state.Group, state.Name, key, stopping),
                token);

        private async ValueTask<ClusterScanResponse> ReadClearPageAsync(
            NativeClusterTopology view, string group, string cacheName, string after, CancellationToken token)
        {
            const int limit = ClusterScanContract.MaximumPageSize;
            var page = await ScanGroupAsync(view, group, cacheName, after, limit, BeginBudget(), token).ConfigureAwait(false);
            return IsValidPage(page, view, group, after, limit)
                ? page
                : throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DataLoss, "Invalid cluster scan response."));
        }

        private async ValueTask<bool> RemoveFromGroupAsync(
            NativeClusterTopology view, string group, string cacheName, string key, CancellationToken token)
        {
            var current = Volatile.Read(ref _client._view);
            if (current?.Revision != view.Revision)
                throw ChangedScanRevision();

            var route = current.RouteFor(key);
            if (route == null || !string.Equals(route.Value.Hint.GroupId, group, StringComparison.Ordinal))
                throw ChangedScanRevision();

            try
            {
                // Removing through a newer owner would change the scope of a partly completed clear.
                // Keep this attempt on its group and do not retry ambiguous writes.
                var budget = BeginBudget();
                if (view.IsRange)
                    _ = await FenceScanAsync(view, cacheName, view.Revision, budget, token).ConfigureAwait(false);
                var selected = route.Value;
                if (selected.Hint.Range is { } stamp)
                    selected = selected with { Hint = selected.Hint with { Range = stamp with { ClearRevision = view.Revision } } };
                var result = await _client.SendToEndpointAsync(
                    in selected,
                    static (client, request, options) => client.RemoveAsync(request, in options),
                    new RemoveAsyncRequest { CacheName = cacheName, Key = key, OperationId = RpcOperationIdentity.New() },
                    in budget,
                    token).ConfigureAwait(false);
                return result.Removed;
            }
            catch (SquirixTransportException failure)
            {
                RemoteRpcErrorMapper.Map(failure);
                throw;
            }
        }

        private async ValueTask<ulong> FenceScanAsync(NativeClusterTopology view, string cacheName, ulong revision, DeadlineBudget budget, CancellationToken token)
        {
            var request = new ClusterScanRequest { CacheName = cacheName, ClusterId = view.Cluster.ToString("N"), Revision = revision };
            foreach (var endpoint in view.Endpoints)
            {
                try
                {
                    var fence = await SendScanAsync(endpoint, request, in budget, token).ConfigureAwait(false);
                    return fence.Revision != 0 && (revision == 0 || fence.Revision == revision)
                        ? fence.Revision
                        : throw ChangedScanRevision();
                }
                catch (SquirixTransportException error) when (error.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded)
                {
                    // Only the catalog leader can confirm a revision with a majority.
                }
            }

            throw NoRoute();
        }

        private async ValueTask<ClusterScanResponse> ScanGroupAsync(
            NativeClusterTopology view,
            string group,
            string cacheName,
            string after,
            int limit,
            DeadlineBudget budget,
            CancellationToken token)
        {
            var request = new ClusterScanRequest
            {
                CacheName = cacheName,
                ClusterId = view.Cluster.ToString("N"),
                GroupId = group,
                Revision = view.Revision,
                AfterKey = after,
                Limit = uint.CreateChecked(limit),
            };
            try
            {
                return await SendScanAsync(view.LeaderFor(group) ?? NoScanLeader(), request, in budget, token).ConfigureAwait(false);
            }
            catch (SquirixTransportException error) when (error.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded)
            {
                var latest = await _client.RefreshAsync(view, budget, token, failedGroup: group).ConfigureAwait(false);
                return latest.Revision == view.Revision
                    ? await SendScanAsync(latest.LeaderFor(group) ?? NoScanLeader(), request, in budget, token).ConfigureAwait(false)
                    : throw ChangedScanRevision();
            }
        }

        private ValueTask<ClusterScanResponse> SendScanAsync(Uri endpoint, ClusterScanRequest request, in DeadlineBudget budget, CancellationToken token)
        {
            lock (_client._lifetime)
                return SendAsync(
                    _client.ClientFor(endpoint),
                    null,
                    static (client, input, options) => client.CallAsync(BinaryOperation.ClusterScan, input, ClusterScanResponse.Parser, in options),
                    request,
                    in budget,
                    token);
        }
    }
}
