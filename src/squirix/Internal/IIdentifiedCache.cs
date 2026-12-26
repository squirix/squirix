using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Internal;

/// <summary>Preserves a logical write identity across SDK routing and transport retries.</summary>
/// <typeparam name="T">Cache value type.</typeparam>
internal interface IIdentifiedCache<T> : ICache<T>
{
    string Namespace { get; }

    Task SetWithIdentityAsync(string key, T? value, CacheEntryOptions? options, string operationId, Action<SetAttempt> observe, CancellationToken cancellationToken);
}
