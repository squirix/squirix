using System;
using System.Threading;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Errors;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Refuses a fixed number of direct insertions before calling the mutation pipeline.</summary>
internal sealed class NativePreflightRefusal
{
    private static readonly string InsertionPath = CacheOperationPaths.Get(BinaryOperation.TryAddEntry);
    private readonly int _refusals;
    private int _calls;

    internal NativePreflightRefusal(int refusals)
    {
        _refusals = refusals;
    }

    internal int Calls => Volatile.Read(ref _calls);

    internal void Register(TestServiceCollection services) =>
        _ = services.AddSingleton(new BinaryCallObserver(Observe));

    private void Observe(CacheRequestContext call)
    {
        if (call.ClusterDirectHint != null && string.Equals(call.Path, InsertionPath, StringComparison.Ordinal) &&
            Interlocked.Increment(ref _calls) <= _refusals)
            throw ServerOpContract.NoLeaderAuthority();
    }
}
