using System;
using System.Collections.Generic;
using Squirix.Server.Composition;

namespace Squirix.Server.TestKit;

/// <summary>Resolves test fixtures and registered node components.</summary>
internal static class TestServiceResolution
{
    extension(IServiceProvider provider)
    {
        internal T GetRequiredService<T>()
        {
            return provider.GetService(typeof(T)) is T value
                ? value
                : throw new InvalidOperationException($"No service for type '{typeof(T)}' has been registered.");
        }

        internal T? GetService<T>() => provider.GetService(typeof(T)) is T value ? value : default;

        internal IEnumerable<T> GetServices<T>() =>
            provider is NodeProvider node ? node.All<T>() : provider.GetService<IEnumerable<T>>() ?? [];
    }
}
