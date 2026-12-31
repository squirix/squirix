using System.Threading;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Runtime.Contracts;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Support;

/// <summary>Factories for shared test doubles.</summary>
internal static class TestDoubles
{
    /// <summary>Creates a cache mock whose encoded-length writes dispatch to the corresponding configured writes.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <returns>The strict cache mock.</returns>
    internal static Mock<IRequestCache<T>> CreateCacheWithEntryWriteOverloads<T>()
    {
        var cache = IRequestCache<T>.Mock(MockBehavior.Strict);
        _ = cache.SetEntryAsync(
            Arg.Any<string>(),
            Arg.Any<CacheKey>(),
            Arg.Any<NodeCacheEntry<T>>(),
            Arg.Any<int?>(),
            Arg.Any<CancellationToken>(),
            Arg.Any<ICacheRequestContext?>()).ReturnsAsync((operationId, cacheKey, entry, _, token, _) => cache.Object.SetEntryAsync(operationId, cacheKey, entry, token));
        _ = cache.TryAddEntryAsync(
            Arg.Any<string>(),
            Arg.Any<CacheKey>(),
            Arg.Any<NodeCacheEntry<T>>(),
            Arg.Any<int?>(),
            Arg.Any<CancellationToken>(),
            Arg.Any<ICacheRequestContext?>()).ReturnsAsync((operationId, cacheKey, entry, _, token, _) => cache.Object.TryAddEntryAsync(operationId, cacheKey, entry, token));
        return cache;
    }

    /// <summary>Creates an <see cref="IMemoryBudgetProvider" /> mock with a fixed available-byte value.</summary>
    /// <param name="availableBytes">Fixed the available memory budget in bytes.</param>
    internal static IMemoryBudgetProvider CreateMemoryBudget(long availableBytes)
    {
        var expectations = IMemoryBudgetProvider.Mock(MockBehavior.Strict);
        _ = expectations.GetTotalAvailableBytes().Returns(availableBytes);
        return expectations.Object;
    }

    /// <summary>Creates an <see cref="IReplicaMembership" /> mock that counts every node a member of every group.</summary>
    /// <returns>The membership.</returns>
    internal static IReplicaMembership CreateReplicaMembers()
    {
        var expectations = IReplicaMembership.Mock(MockBehavior.Strict);
        _ = expectations.IsMember(Arg.Any<string>(), Arg.Any<string>()).Returns(true);
        return expectations.Object;
    }
}
