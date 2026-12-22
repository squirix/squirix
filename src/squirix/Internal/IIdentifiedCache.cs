using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Internal;

/// <summary>Preserves a logical write identity across SDK routing and transport retries.</summary>
internal interface IIdentifiedCache<T> : ICache<T>
{
    string Namespace { get; }

    Task SetWithIdentityAsync(string key, T? value, CacheEntryOptions? options, string operationId, CancellationToken cancellationToken);
}
