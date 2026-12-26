using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Transport;

namespace Squirix.RegisterTestKit;

internal static class RegisterCapture
{
    internal const string OwnerUnreachable = Frames.OwnerUnreachableDetail;
    internal const string Retry = ClusterNativeRedirect.Retry;

    internal static async Task<CacheValueResult<long>> ReadRegisterAsync(this RegisterHistory history, ICache<long> cache, string key, CancellationToken token)
    {
        Validate(history, cache);
        var id = Guid.NewGuid().ToString("N");
        var (client, invoke, start) = history.Begin(cache);
        CacheValueResult<long> read;
        try
        {
            read = await cache.GetValueAsync(key, token);
        }
        catch
        {
            var (failure, stopped) = history.End();
            history.RecordReadFailure(key, start, stopped, new RegisterStamp(client, id, invoke, failure, true));
            throw;
        }

        var (completion, end) = history.End();
        if (read is { Found: true, Value: <= 0 })
            throw new InvalidOperationException("A present register must hold a positive value.");
        history.RecordRead(
            new RegisterRead(key, start, end, read.Found ? read.Value : 0L)
            {
                Stamp = new RegisterStamp(client, id, invoke, completion, false),
            });
        return read;
    }

    internal static async Task<(RegisterHistory History, string? Sent)> RecordRefusalAsync(
        CacheTransportStatusCode code,
        string detail,
        string key,
        CancellationToken token,
        bool loseFirstReply = false)
    {
        string? sent = null;
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(5), loseFirstReply ? 2 : 1, TimeSpan.Zero, TimeSpan.Zero, peer: "register");
        await using var client = new BinaryCacheClient(
            new Uri("https://localhost"),
            null,
            null,
            (_, request, _, _) =>
            {
                if (request is not SetEntryAsyncRequest write)
                    throw new InvalidOperationException("Expected a SET request.");

                var first = sent == null;
                sent = write.OperationId;
                var status = first && loseFirstReply ? new CallStatus(CacheTransportStatusCode.Unavailable, "lost reply") : new CallStatus(code, detail);
                return Task.FromException<WireMessage>(new SquirixTransportException(in status));
            });
        await using var pool = new RefusalPool(new NodeClient(client, policy));
        var cache = new RemoteCache<long>(
            "demo",
            new EndpointFailover(["node"], "node", TimeSpan.FromSeconds(30), TimeProvider.System),
            pool,
            RemoteClientSessionFactory.CreateSerializer());
        var workload = new RegisterWorkload(cache, cache, [key]);
        await workload.RunAsync(1, 0, token);
        var history = workload.History;
        var (identity, invocation, start) = history.Begin(cache);
        var (completion, end) = history.End();
        history.RecordRead(
            new RegisterRead(key, start, end, 1)
            {
                Stamp = new RegisterStamp(identity, Guid.NewGuid().ToString("N"), invocation, completion, false),
            });
        return (history, sent);
    }

    internal static async Task WriteRegisterAsync(this RegisterHistory history, ICache<long> cache, string key, long value, CancellationToken token)
    {
        Validate(history, cache);
        var id = Guid.CreateVersion7().ToString("N");
        var (client, invoke, start) = history.Begin(cache);
        var attempts = ImmutableArray.CreateBuilder<RegisterAttempt>();
        var uncertain = false;
        var acked = false;
        var refused = false;
        try
        {
            if (cache is IIdentifiedCache<long> remote)
                await remote.SetWithIdentityAsync(key, value, null, id, Observe, token);
            else
                await cache.SetAsync(key, value, cancellationToken: token);
            acked = true;
        }
        catch (SquirixTransportException error) when (RegisterAttempt.Refusal(error))
        {
            refused = !uncertain;
            throw;
        }
        finally
        {
            var (completion, end) = history.End();
            history.RecordWrite(
                new RegisterWrite(key, value, start, end, acked)
                {
                    Attempts = attempts.ToImmutable(),
                    Stamp = new RegisterStamp(client, id, invoke, completion, refused),
                });
        }

        return;

        void Observe(SetAttempt attempt)
        {
            var item = RegisterAttempt.Capture(attempts.Count + 1, in attempt);
            attempts.Add(item);
            uncertain |= string.Equals(item.Outcome, "info", StringComparison.Ordinal);
        }
    }

    private static void Validate(RegisterHistory history, ICache<long> cache)
    {
        if (history.Namespace != null && (cache is not IIdentifiedCache<long> remote || !string.Equals(remote.Namespace, history.Namespace, StringComparison.Ordinal)))
            throw new InvalidOperationException("Register namespace changed during capture.");
    }

    private sealed class RefusalPool : IClientPool
    {
        private readonly NodeClient _node;

        internal RefusalPool(NodeClient node)
        {
            _node = node;
        }

        public void BeginDrain() => throw new InvalidOperationException("Unexpected drain during the refusal probe.");

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        public NodeClient ForNode(string nodeId) =>
            string.Equals(nodeId, "node", StringComparison.Ordinal) ? _node : throw new ArgumentException("Unexpected node.", nameof(nodeId));
    }
}
