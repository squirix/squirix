using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

public sealed partial class ClusterManagement
{
    /// <summary>Watches local changes after a snapshot. A resynchronization marker ends the sequence and requires a new snapshot.</summary>
    /// <param name="query">The last rendered snapshot or processed event position.</param>
    /// <param name="cancellationToken">Cancels enumeration.</param>
    /// <returns>Observations in local publication order. Dispose the enumerator when finished.</returns>
    /// <exception cref="ArgumentException">The cursor is malformed.</exception>
    /// <exception cref="InvalidOperationException">Dynamic clustering is disabled or all 32 embedded subscriptions are occupied.</exception>
    public IAsyncEnumerable<ClusterEvent> WatchAsync(ClusterWatchQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        cancellationToken.ThrowIfCancellationRequested();
        var events = _handle.Placement().Events;
        return string.IsNullOrEmpty(query.Cursor) || events.Log.ReadNext(query.Cursor, out _) == ClusterEventLog.ReadStatus.InvalidCursor
            ? throw new ArgumentException("Invalid cluster event cursor.", nameof(query))
            : WatchCoreAsync(query.Cursor, cancellationToken);

        async IAsyncEnumerable<ClusterEvent> WatchCoreAsync(string cursor, [EnumeratorCancellation] CancellationToken token)
        {
            using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token, _handle.ApplicationStopping);
            using var subscription = events.Subscribe(lifetime.Token);
            while (true)
            {
                lifetime.Token.ThrowIfCancellationRequested();
                var status = events.Log.ReadNext(cursor, out var entry);
                if (status == ClusterEventLog.ReadStatus.CaughtUp)
                {
                    await events.Log.WaitForChangeAsync(cursor, lifetime.Token).ConfigureAwait(false);
                    continue;
                }

                yield return events.Project(entry);
                if (entry == null)
                    yield break;

                cursor = entry.Cursor;
            }
        }
    }
}
