using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Node.Observability;
using Squirix.Server.Utils;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>
/// Simulates a lost response on the hop from an entry node to a key owner: the owner executes the forwarded mutation and records its outcome,
/// and the entry node loses the first response. The fault can also refuse subsequent attempts.
/// </summary>
/// <remarks>Only value reads, entry writes and distributed access forwards of armed keys are affected.</remarks>
internal sealed class LostForwardResponseProbe
{
    private readonly ConcurrentDictionary<string, KeyFault> _faults = new(StringComparer.Ordinal);

    /// <summary>Gets the number of forwards the entry node attempted for the key, including the ones refused without reaching the owner.</summary>
    /// <param name="key">The armed key.</param>
    /// <returns>The attempt count.</returns>
    internal int ForwardAttempts(string key) => _faults[key].Attempts;

    /// <summary>Arms the fault for one key.</summary>
    /// <param name="key">The key whose first forwarded mutation loses its response.</param>
    /// <param name="afterOwnerExecuted">Runs once after the owner executed the first forward and before the entry node observes the loss.</param>
    internal void Lose(string key, Func<Task> afterOwnerExecuted) => _faults[key] = new KeyFault(afterOwnerExecuted, false);

    internal void LoseOnce(string key, Func<Task> afterOwnerExecuted) => _faults[key] = new KeyFault(afterOwnerExecuted, true);

    /// <summary>Gets the number of forwards for the key that reached the owner and completed there.</summary>
    /// <param name="key">The armed key.</param>
    /// <returns>The count of owner executions.</returns>
    internal int OwnerExecutions(string key) => _faults[key].OwnerExecutions;

    /// <summary>Wraps the node client pool so forwarded calls pass through the fault.</summary>
    /// <param name="services">The node service collection.</param>
    /// <exception cref="InvalidOperationException">Thrown when the node does not register a factory-built client pool.</exception>
    internal void Register(TestServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        TestServiceRegistration? original = null;
        for (var i = services.Count - 1; i >= 0 && original == null; i--)
        {
            if (services[i].ServiceType == typeof(IServerClientPool))
                original = services[i];
        }

        var factory = ThrowHelper.Required(original?.ImplementationFactory, "The node does not register a factory-built client pool.");
        _ = services.Remove(original!);
        _ = services.AddSingleton<IServerClientPool>(sp => new LossyPool(
            ThrowHelper.Required(factory(sp) as IServerClientPool, "The client pool factory returned another type."),
            this));
    }

    private sealed class KeyFault
    {
        private int _attempts;
        private int _ownerExecutions;

        internal KeyFault(Func<Task> afterOwnerExecuted, bool allowRetry)
        {
            AfterOwnerExecuted = afterOwnerExecuted;
            AllowRetry = allowRetry;
        }

        internal Func<Task> AfterOwnerExecuted { get; }

        internal bool AllowRetry { get; }

        internal int Attempts => Volatile.Read(ref _attempts);

        internal int OwnerExecutions => Volatile.Read(ref _ownerExecutions);

        internal void MarkOwnerExecuted() => _ = Interlocked.Increment(ref _ownerExecutions);

        internal int NextAttempt() => Interlocked.Increment(ref _attempts);
    }

    private sealed class LossyClient : IPeerDeadlineClient
    {
        private readonly IPeerClient _inner;
        private readonly LostForwardResponseProbe _probe;

        internal LossyClient(IPeerClient inner, LostForwardResponseProbe probe)
        {
            _inner = inner;
            _probe = probe;
        }

        public Task<T> SendAsync<T>(PeerOperation operation, WireMessage request, WireParser<T> parser, CancellationToken cancellationToken)
            where T : WireMessage => SendWithDeadlineAsync(operation, request, parser, null, cancellationToken);

        public async Task<T> SendWithDeadlineAsync<T>(
            PeerOperation operation,
            WireMessage request,
            WireParser<T> parser,
            ServerDeadlineBudget? budget,
            CancellationToken cancellationToken)
            where T : WireMessage
        {
            var key = request switch
            {
                RemoveAsyncRequest r => r.Key,
                GetDistributedAsyncRequest r => r.Key,
                GetValueAsyncRequest r => r.Key,
                GetOrAddAsyncRequest r => r.Key,
                RefreshDistributedAsyncRequest r => r.Key,
                SetEntryAsyncRequest r => r.Key,
                TryAddEntryAsyncRequest r => r.Key,
                _ => null,
            };
            if (key == null || !_probe._faults.TryGetValue(key, out var fault))
                return await PeerDeadline.SendAsync(_inner, operation, request, parser, budget, cancellationToken).ConfigureAwait(false);

            var firstAttempt = fault.NextAttempt() == 1;
            if (!firstAttempt && !fault.AllowRetry)
                throw new ServerCallException(FrameStatus.Unavailable, "Injected: key owner connection is down.");

            var reply = await PeerDeadline.SendAsync(_inner, operation, request, parser, budget, cancellationToken).ConfigureAwait(false);
            fault.MarkOwnerExecuted();
            if (!firstAttempt)
                return reply;

            await fault.AfterOwnerExecuted().ConfigureAwait(false);
            throw new ServerCallException(FrameStatus.Unavailable, "Injected: the owner response was lost.");
        }
    }

    private sealed class LossyPool : IServerClientPool
    {
        private readonly IServerClientPool _inner;
        private readonly LostForwardResponseProbe _probe;

        internal LossyPool(IServerClientPool inner, LostForwardResponseProbe probe)
        {
            _inner = inner;
            _probe = probe;
        }

        public int PeerCount => _inner.PeerCount;

        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        public IPeerClient ForNode(string nodeId) => new LossyClient(_inner.ForNode(nodeId), _probe);

        public ServerChannelLease LeaseChannel(string nodeId, CancellationToken cancellationToken) => _inner.LeaseChannel(nodeId, cancellationToken);

        public IServerCallPolicy PolicyFor(string nodeId) => _inner.PolicyFor(nodeId);
    }
}
