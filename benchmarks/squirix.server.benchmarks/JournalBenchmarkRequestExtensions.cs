using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.App.Decorators;

namespace Squirix.Server.Benchmarks;

/// <summary>Adapts the context-free calls shared with the pinned baseline to the current decorator.</summary>
internal static class JournalBenchmarkRequestExtensions
{
    extension(JournalLoggingCacheDecorator<string> decorator)
    {
        internal ValueTask SetEntryAsync(
            string operationId,
            string cacheName,
            string key,
            NodeCacheEntry<string> entry,
            CancellationToken cancellationToken) => decorator.SetEntryAsync(operationId, cacheName, key, entry, null, cancellationToken);

        internal ValueTask<bool> TouchAsync(
            string operationId,
            string cacheName,
            string key,
            TimeSpan expiration,
            CancellationToken cancellationToken) => decorator.TouchAsync(operationId, cacheName, key, expiration, null, cancellationToken);

        internal ValueTask<bool> UpdateAsync(
            string operationId,
            string cacheName,
            string key,
            string? value,
            CancellationToken cancellationToken) => decorator.UpdateAsync(operationId, cacheName, key, value, null, cancellationToken);
    }
}
