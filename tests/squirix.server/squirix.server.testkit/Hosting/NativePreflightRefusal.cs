using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Errors;
using Squirix.Server.TestKit.Networking;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Refuses a fixed number of direct insertions before calling the mutation pipeline.</summary>
internal sealed class NativePreflightRefusal
{
    private static readonly string InsertionPath = CacheOperationPaths.Get(BinaryOperation.TryAddEntry);
    private readonly ConcurrentQueue<(string Node, ClusterDirectHint Hint, string Key, string Operation)> _attempts = new();
    private readonly int _refusals;
    private int _calls;

    internal NativePreflightRefusal(int refusals)
    {
        _refusals = refusals;
    }

    internal int Calls => Volatile.Read(ref _calls);

    internal void Register(TestServiceCollection services, string nodeId) =>
        _ = services.AddSingleton(new BinaryCallObserver(call => Observe(call, nodeId)));

    internal async Task<bool> IsSingleOperationOnAsync(
        (string Node, Uri Endpoint, ulong Term) leader, (string Group, ulong Epoch) placement, string key, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(leader.Endpoint);
        var route = await DynamicTopologyProbe.ReadLeaderHintAsync(new CacheWireClient(channel), leader.Endpoint, placement, key, token)
            .ConfigureAwait(false);
        if (route is not { Range: not null } expected || expected.Term != leader.Term)
            return false;

        string? operation = null;
        foreach (var attempt in _attempts)
        {
            operation ??= attempt.Operation;
            if (!string.Equals(leader.Node, attempt.Node, StringComparison.Ordinal) || attempt.Hint != expected ||
                !string.Equals(key, attempt.Key, StringComparison.Ordinal) ||
                !string.Equals(operation, attempt.Operation, StringComparison.Ordinal))
                return false;
        }

        return !string.IsNullOrEmpty(operation);
    }

    private void Observe(CacheRequestContext call, string nodeId)
    {
        if (call.DirectCall is not { } direct || !string.Equals(call.Path, InsertionPath, StringComparison.Ordinal))
            return;

        var request = TryAddEntryAsyncRequest.Parser.ParseBorrowed(direct.Body);
        _attempts.Enqueue((nodeId, direct.Hint, request.Key, request.OperationId));
        if (Interlocked.Increment(ref _calls) <= _refusals)
            throw ServerOpContract.NoLeaderAuthority();
    }
}
