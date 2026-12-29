using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class Cluster
{
    /// <summary>Watches local changes after a snapshot. A resynchronization marker ends the sequence and requires a new snapshot.</summary>
    /// <param name="cursor">The last rendered snapshot or processed event position.</param>
    /// <param name="cancellationToken">Cancels enumeration.</param>
    /// <returns>Observations in local publication order. Dispose the enumerator when finished.</returns>
    /// <exception cref="ArgumentException">The cursor is malformed.</exception>
    /// <exception cref="InvalidOperationException">Dynamic clustering is disabled or all 32 embedded subscriptions are occupied.</exception>
    public IAsyncEnumerable<ChangeEvent> WatchAsync(string cursor, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(cursor);
        cancellationToken.ThrowIfCancellationRequested();
        var events = Placement.Events;
        return string.IsNullOrEmpty(cursor) || events.Log.ReadNext(cursor, out _) == ClusterEventLog.ReadStatus.InvalidCursor
            ? throw new ArgumentException("Invalid cluster event cursor.", nameof(cursor))
            : WatchCoreAsync(cursor, cancellationToken);

        async IAsyncEnumerable<ChangeEvent> WatchCoreAsync(string cursor, [EnumeratorCancellation] CancellationToken token)
        {
            using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token, _stopping);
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
