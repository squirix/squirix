namespace Squirix.Server.Acorin;

/// <summary>Process-local physical cache for operations.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal interface ICacheStore<T> : ICacheReadOperations<T>, ICacheMutationOperations<T>, ICacheRecovery<T>, ICacheStats;
