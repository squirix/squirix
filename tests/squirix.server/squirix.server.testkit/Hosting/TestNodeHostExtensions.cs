using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Test-only shortcuts over <see cref="ITestNodeHost" /> services.</summary>
internal static class TestNodeHostExtensions
{
    /// <param name="host">A started in-process test node.</param>
    extension(ITestNodeHost host)
    {
        /// <summary>Finds a cache key owned by the given node.</summary>
        /// <param name="cacheName">Target cache namespace.</param>
        /// <param name="owner">Expected owner node identifier.</param>
        /// <returns>A key owned by <paramref name="owner" />.</returns>
        /// <exception cref="InvalidOperationException">Thrown when no owned key was found.</exception>
        internal string FindKeyOwnedBy(string cacheName, string owner)
        {
            ArgumentNullException.ThrowIfNull(host);
            var locator = host.Services.GetRequiredService<INodeLocator>();
            for (var i = 0; i < 10_000; i++)
            {
                var candidate = $"{cacheName}-{i}";
                if (string.Equals(locator.GetOwner(cacheName, candidate), owner, StringComparison.Ordinal))
                    return candidate;
            }

            throw new InvalidOperationException($"No key owned by '{owner}' was found.");
        }

        /// <summary>Resolves the node's logical namespaced cache after validating the cache name.</summary>
        /// <typeparam name="T">Cached value type.</typeparam>
        /// <param name="cacheName">Target cache namespace.</param>
        /// <returns>The requested cache.</returns>
        internal IRequestCache<T> GetCache<T>(string cacheName)
        {
            ArgumentNullException.ThrowIfNull(host);
            _ = ServerCacheName.ParsePublic(cacheName);
            return host.Services.GetRequiredService<IRequestCache<T>>();
        }

        /// <summary>Resolves a required service from the node's root service provider.</summary>
        /// <typeparam name="T">Service type.</typeparam>
        /// <returns>The resolved service.</returns>
        internal T GetRequiredService<T>()
            where T : notnull
        {
            ArgumentNullException.ThrowIfNull(host);
            return host.Services.GetRequiredService<T>();
        }

        internal Uri? GetRespUri() => host.GetRequiredService<NativeClientService>().RespUri;

        /// <summary>Resolves a service from the node's root service provider, if registered.</summary>
        /// <typeparam name="T">Service type.</typeparam>
        /// <returns>The resolved service, or <see langword="null" /> when not registered.</returns>
        internal T? GetService<T>()
        {
            ArgumentNullException.ThrowIfNull(host);
            return host.Services.GetService(typeof(T)) is T service ? service : default;
        }

        /// <summary>Resolves all registrations of a service in node registration order.</summary>
        /// <typeparam name="T">Service type.</typeparam>
        /// <returns>The registered services.</returns>
        internal IEnumerable<T> GetServices<T>()
        {
            ArgumentNullException.ThrowIfNull(host);
            return host.Services.GetServices<T>();
        }

        /// <summary>Seeds a binary entry through the logical mutation pipeline for exported-client read tests.</summary>
        /// <param name="cacheName">Target cache namespace.</param>
        /// <param name="key">Entry key.</param>
        /// <param name="value">Source bytes, copied before mutation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The write operation.</returns>
        internal ValueTask SeedBinaryAsync(string cacheName, string key, ReadOnlyMemory<byte> value, CancellationToken cancellationToken) => host.GetCache<StoredValue>(cacheName)
           .SetEntryAsync(Guid.NewGuid().ToString("N"), new CacheKey(cacheName, key), new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(value.ToArray())), cancellationToken);
    }
}
