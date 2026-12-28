using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>An entry node routes a client write to the leader of the key's group, never to a stopped leader, and ends it within one deadline.</summary>
public abstract class LeaderRoutingFixture : NodeIntegrationTestBase
{
    private protected const string CacheName = "default";

    /// <summary>
    /// The most writes the client sends once the owner stopped, where each failed one waits for a new leader before the next, and the most
    /// times a warm-up write is sent.
    /// </summary>
    private protected const int MaxWrites = 5;

    private protected const string OwnerId = "node-a";

    /// <summary>Bounds every wait for an election and every client call; the timeouts below elect within seconds.</summary>
    private protected static readonly TimeSpan Bound = TimeSpan.FromSeconds(90);

    /// <summary>
    /// The election timeout of the members that elect a successor where nothing waits for the old leader to step down because it stopped
    /// instead of being cut off. The owner holds its group from the start without an election, so the successor may campaign sooner.
    /// </summary>
    private protected static readonly TimeSpan ShortElectionTimeout = TimeSpan.FromSeconds(3);

    private protected static readonly string[] Nodes = [OwnerId, "node-b", "node-c"];

    /// <summary>Tells whether a node follows the leader of the owner group.</summary>
    /// <param name="node">The node.</param>
    /// <param name="leader">The leader.</param>
    /// <param name="term">The term of the leader when the node follows it.</param>
    /// <returns><see langword="true" /> once the node knows the leader.</returns>
    private protected static bool Follows(ITestNodeHost node, string leader, out ulong term)
    {
        var known = Table(node).TryGetLeader(OwnerId, out var route) && string.Equals(route.NodeId, leader, StringComparison.Ordinal);
        term = known ? route.Term : 0;
        return known;
    }

    /// <summary>Finds a key of the owner group as the ring of a node places it.</summary>
    /// <param name="node">The node whose ring is read.</param>
    /// <param name="ordinal">How many keys of the owner group to skip, so that two writes use distinct keys.</param>
    /// <returns>The key.</returns>
    /// <exception cref="InvalidOperationException">The first thousand keys hold too few of the owner.</exception>
    private protected static string KeyOwnedByOwner(ITestNodeHost node, int ordinal = 0)
    {
        var ownership = node.GetRequiredService<INodeOwnershipResolver>();
        _ = ServerCacheName.TryParsePublic(CacheName, out var canonical);
        var skipped = 0;
        for (var i = 0; i < 1000; i++)
        {
            var key = "routed-" + i.ToString(CultureInfo.InvariantCulture);
            if (!string.Equals(ownership.GetOwner(canonical!, key), OwnerId, StringComparison.Ordinal))
                continue;

            if (skipped == ordinal)
                return key;

            skipped++;
        }

        throw new InvalidOperationException($"The first thousand keys hold too few of {OwnerId}.");
    }

    /// <summary>Waits until one of the given nodes has authority over the owner group, and returns the one of the highest term.</summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="candidates">The running nodes that may lead.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The leader.</returns>
    private protected static async Task<string> LeaderAsync(TestCluster<IntegrationStartOptions> cluster, string[] candidates, CancellationToken cancellationToken)
    {
        var leader = string.Empty;
        await cluster.WaitUntilAsync(
            nodes =>
            {
                var highest = 0UL;
                foreach (var candidate in candidates)
                {
                    if (Table(nodes[candidate]).HasLocalAuthority(OwnerId, out var term) && term > highest)
                        (leader, highest) = (candidate, term);
                }

                return highest != 0;
            },
            Bound,
            TimeProvider.System,
            cancellationToken);
        return leader;
    }

    private protected static IntegrationStartOptions Options(string scope, bool failover, Action<TestServiceCollection>? configure = null, bool shortElection = false) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        CleanTestDir = true,
        ExtraScope = scope,
        AutomaticFailoverEnabled = failover,
        QuorumReadsEnabled = failover,
        ServicesConfigure = services =>
        {
            _ = services.AddSingleton(
                new ElectionTimerOptions
                {
                    ElectionTimeout = shortElection ? ShortElectionTimeout : TimeSpan.FromSeconds(4),
                    HeartbeatInterval = TimeSpan.FromMilliseconds(250),
                    MaxJitter = shortElection ? TimeSpan.FromSeconds(1) : TimeSpan.FromSeconds(2),
                    VoteRpcTimeout = TimeSpan.FromSeconds(2),
                });
            configure?.Invoke(services);
        },
    };

    private protected static IGroupLeaderTable Table(ITestNodeHost host) => host.GetRequiredService<IGroupLeaderTable>();

    /// <summary>
    /// Commits a write of another key of the owner group through the entry node, sending it again with the same operation id while its
    /// forward times out, as the client library retries.
    /// </summary>
    /// <remarks>
    /// A forward is sent once under a fixed per-attempt timeout. The first one from a node pays the mTLS handshake to its target and the
    /// first commit of the leader, which under load can outlast that timeout; the write under test then finds both warm.
    /// </remarks>
    /// <param name="client">The client of the entry node.</param>
    /// <param name="key">A key of the owner group the write under test does not use.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    private protected static async Task WarmUpAsync(CacheWireClient client, string key, CancellationToken cancellationToken)
    {
        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = "warm", Version = 1 }.MapToWire(),
        };

        var outcomes = new List<string>();
        ServerCallException? refusal;
        do
        {
            refusal = await Calls.SetAsync(client, request, cancellationToken);
            outcomes.Add(refusal == null ? "OK" : refusal.Message);
        }
        while (refusal is { StatusCode: FrameStatus.DeadlineExceeded } && outcomes.Count < MaxWrites);

        _ = await Assert.That(refusal).IsNull().Because($"the warm-up write must commit; writes: {string.Join("; ", outcomes)}");
    }

    /// <summary>The client calls the tests send through an entry node.</summary>
    private protected static class Calls
    {
        /// <summary>Sends a write within <see cref="Bound" /> and returns its refusal.</summary>
        /// <param name="client">The client of the entry node.</param>
        /// <param name="request">The write.</param>
        /// <param name="cancellationToken">The test cancellation token.</param>
        /// <returns>The refusal; <see langword="null" /> when the write succeeded.</returns>
        internal static async Task<ServerCallException?> SetAsync(CacheWireClient client, SetEntryAsyncRequest request, CancellationToken cancellationToken)
        {
            try
            {
                _ = await client.SetEntryAsync(request, DateTime.UtcNow.Add(Bound), cancellationToken);
                return null;
            }
            catch (ServerCallException ex)
            {
                return ex;
            }
        }

        /// <summary>Builds a write of <paramref name="value" /> to <paramref name="key" /> with a new operation id.</summary>
        /// <param name="key">The key.</param>
        /// <param name="value">The value.</param>
        /// <returns>The write.</returns>
        internal static SetEntryAsyncRequest Write(string key, string value) => new()
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = CacheName,
            Key = key,
            Entry = new NodeCacheEntry<object?> { Value = value, Version = 1 }.MapToWire(),
        };
    }
}
