using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Internal;

/// <summary>Preserves a logical write identity across SDK routing and transport retries.</summary>
internal interface IIdentifiedCache<T> : ICache<T>
{
    string Namespace { get; }

    Task SetWithIdentityAsync(string key, T? value, CacheEntryOptions? options, string operationId, Action<SetAttempt> observe, CancellationToken cancellationToken);
}

/// <summary>One invocation of the SDK write transport, including any pre-submission failure.</summary>
internal readonly record struct SetAttempt(
    string Cache, string Key, string Operation, string Endpoint, string? Group, ulong? Term, ulong? Epoch,
    bool Asking, long Start, long End, Exception? Failure);
