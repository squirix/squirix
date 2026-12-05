using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Internal;

/// <summary>Accumulates one group's acknowledged removals up to its first failed attempt.</summary>
internal static class RemoteClearGroup
{
    internal static async Task<CacheClearGroupResult> RunAsync<TState>(
        string group,
        TState state,
        Func<TState, string, CancellationToken, ValueTask<ClusterScanResponse>> readPage,
        Func<TState, string, CancellationToken, ValueTask<bool>> remove,
        CancellationToken token)
    {
        long removed = 0;
        try
        {
            var after = string.Empty;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                var page = await readPage(state, after, token).ConfigureAwait(false);
                for (var i = 0; i < page.Keys.Count; i++)
                {
                    if (await remove(state, page.Keys[i], token).ConfigureAwait(false))
                        removed++;
                }

                if (!page.More)
                    return new CacheClearGroupResult(group, removed, null);

                after = page.AfterKey;
            }
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            return new CacheClearGroupResult(group, removed, error);
        }
    }
}
