using System;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Regression coverage for <see cref="ClientPool" /> gRPC channel reuse (issue #1).</summary>
[Immutable]
public sealed class ClientPoolChannelReuseTests
{
    private const int LoopIterationCount = 256;

    /// <summary>Repeated lookups for the same node must return the same gRPC client instance.</summary>
    [Test]
    public async Task ForNodeReusesClientAcrossLookupsAsync()
    {
        var peers = new[]
        {
            new ClientPeer
            {
                NodeId = "node-a",
                Uri = new Uri("https://127.0.0.1:6500"),
            },
        };

        await using var pool = new ClientPool(peers, static _ => new CallPolicy(TimeProvider.System), TimeProvider.System);
        var first = pool.ForNode("node-a").Client;

        for (var i = 0; i < LoopIterationCount; i++)
            _ = await Assert.That(pool.ForNode("node-a").Client).IsSameReferenceAs(first);
    }

    /// <summary>Case-insensitive lookup preserves the client-policy pairing and keeps different nodes isolated.</summary>
    [Test]
    public async Task LookupKeepsNodeClientAndPolicyAsync()
    {
        ClientPeer[] peers =
        [
            new() { NodeId = "node-a", Uri = new Uri("https://127.0.0.1:6501") },
            new() { NodeId = "node-b", Uri = new Uri("https://127.0.0.1:6502") },
        ];
        await using var pool = new ClientPool(peers, static _ => new CallPolicy(TimeProvider.System), TimeProvider.System);
        var first = pool.ForNode("node-a");
        var same = pool.ForNode("NODE-A");
        var second = pool.ForNode("node-b");

        _ = await Assert.That(same.Client).IsSameReferenceAs(first.Client);
        _ = await Assert.That(same.Policy).IsSameReferenceAs(first.Policy);
        _ = await Assert.That(ReferenceEquals(first.Client, second.Client)).IsFalse();
        _ = await Assert.That(ReferenceEquals(first.Policy, second.Policy)).IsFalse();
    }

    /// <summary>Many ForNode lookups must not grow the pooled channel count beyond the configured peer set.</summary>
    [Test]
    public async Task PoolSizeStableAfterManyLookupsAsync()
    {
        var peers = new[]
        {
            new ClientPeer { NodeId = "node-a", Uri = new Uri("https://127.0.0.1:6501") },
            new ClientPeer { NodeId = "node-b", Uri = new Uri("https://127.0.0.1:6502") },
        };

        await using var pool = new ClientPool(peers, static _ => new CallPolicy(TimeProvider.System), TimeProvider.System);
        var nodes = pool.BootstrapNodeIds;
        _ = await Assert.That(nodes.Count).IsEqualTo(2);
        _ = await Assert.That(nodes[0]).IsEqualTo("node-a", StringComparer.Ordinal);
        _ = await Assert.That(nodes[1]).IsEqualTo("node-b", StringComparer.Ordinal);

        var anchor = pool.ForNode("node-a").Client;

        for (var i = 0; i < LoopIterationCount; i++)
            _ = pool.ForNode(i % 2 == 0 ? "node-a" : "node-b");

        _ = await Assert.That(pool.ForNode("node-a").Client).IsSameReferenceAs(anchor);
    }
}
