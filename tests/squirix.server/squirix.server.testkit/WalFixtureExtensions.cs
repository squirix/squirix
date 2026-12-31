using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.TestKit;

/// <summary>Drives the WAL directly for storage fixtures that have no in-memory cache.</summary>
internal static class WalFixtureExtensions
{
    extension(IJournalCoordinator journal)
    {
        internal ValueTask AppendPutAsync(CacheKey key, ReadOnlyMemory<byte> payload, CancellationToken token) =>
            AppendAsync(journal, key, payload, token);

        internal ValueTask AppendRemoveAsync(CacheKey key, CancellationToken token) =>
            AppendAsync(journal, key, null, token);

        internal async ValueTask CaptureSnapshotAsync<TState>(
            TState state,
            Func<TState, ulong, CancellationToken, ValueTask> capture,
            CancellationToken token)
        {
            _ = await journal.ExecuteSnapshotCutAsync(
                (state, capture),
                static async (args, through, stopping) =>
                {
                    await args.capture(args.state, through, stopping).ConfigureAwait(false);
                    return through;
                },
                static (_, _, through, _) => ValueTask.FromResult(through),
                token).ConfigureAwait(false);
        }
    }

    private static async ValueTask AppendAsync(IJournalCoordinator journal, CacheKey key, ReadOnlyMemory<byte>? payload, CancellationToken token)
    {
        await journal.WaitForStartupAsync(token).ConfigureAwait(false);
        var route = new WalMutationRoute(journal.ReadyQueue!, static _ => 0);
        var reservation = await route.ReserveAsync(key, payload?.Length ?? 0, false, token).ConfigureAwait(false);
        try
        {
            if (payload is { } bytes)
                reservation.PublishPut(key, bytes);
            else
                reservation.PublishRemove(key);

            _ = await reservation.ApplyAsync(0, static (value, _) => ValueTask.FromResult(value)).ConfigureAwait(false);
        }
        finally
        {
            if (reservation.IsTaken)
                reservation.Abort();
        }
    }
}
