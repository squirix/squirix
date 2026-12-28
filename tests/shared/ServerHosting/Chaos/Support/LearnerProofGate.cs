using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.TestKit;

namespace Squirix.Testing.ServerHosting.Support;

internal sealed class LearnerProofGate
{
    private string? _group;

    internal void Bind(TestServiceCollection services) => _ = services.RemoveAll<IReplicaBootstrapGateway>()
                                                                      .AddSingleton<IReplicaBootstrapGateway>(sp => new Gateway(
                                                                           this,
                                                                           new ReplicaBootstrapRpcGateway(sp.Require<IServerClientPool>())));

    internal void Hold(string group) => Volatile.Write(ref _group, group);

    internal void Release() => Volatile.Write(ref _group, null);

    private sealed class Gateway : IReplicaBootstrapGateway
    {
        private readonly LearnerProofGate _gate;
        private readonly IReplicaBootstrapGateway _inner;

        internal Gateway(LearnerProofGate gate, IReplicaBootstrapGateway inner)
        {
            _gate = gate;
            _inner = inner;
        }

        public Task<ReplicaMemberStatus> GetStatusAsync(string nodeId, ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            // Withhold only the catalog's learner observation, leaving repair and elections live.
            return header.Term == 0 && string.Equals(nodeId, "n4", StringComparison.Ordinal) &&
                string.Equals(header.GroupId, Volatile.Read(ref _gate._group), StringComparison.Ordinal)
                    ? throw new IOException("The learner status is temporarily unavailable to the catalog.")
                    : _inner.GetStatusAsync(nodeId, header, cancellationToken);
        }

        public Task<ReplicaBootstrapOfferResult> OfferAsync(string nodeId, ReplicaRpcHeader header, CancellationToken cancellationToken) =>
            _inner.OfferAsync(nodeId, header, cancellationToken);
    }
}
