using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Storage;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests;

/// <summary>Exercises public admission and transport of large single-copy writes.</summary>
public sealed class EntryPayloadLimitIntegrationTests : NodeIntegrationTestBase
{
    private const string CacheName = "default";
    private const string NodeA = "node-a";
    private const string NodeB = "node-b";

    /// <summary>Large requests and replies keep their complete value when routed through another node.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardedUpdatePreservesLargePayload(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(NodeA, NodeB, cancellationToken: cancellationToken);
        var key = cluster[NodeB].FindKeyOwnedBy(CacheName, NodeB);
        using var channel = CreateBinaryChannel(cluster[NodeA].Uri);
        var client = new CacheWireClient(channel);
        _ = await client.SetEntryAsync(
            new SetEntryAsyncRequest
            {
                CacheName = CacheName,
                Key = key,
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "original" } },
            },
            cancellationToken: cancellationToken);

        var data = new byte[9 * 1024 * 1024];
        data[^1] = 42;
        var update = await client.UpdateAsync(
            new UpdateAsyncRequest
            {
                CacheName = CacheName,
                Key = key,
                Entry = new CacheEntryWire { Value = CacheValue.FromOwnedBinary(data) },
            },
            cancellationToken: cancellationToken);

        _ = await Assert.That(update.Updated).IsTrue();
        var result = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = CacheName, Key = key }, cancellationToken: cancellationToken);
        _ = await Assert.That(result.Found).IsTrue();
        _ = await Assert.That(result.Value!.BinaryValue.Span.SequenceEqual(data)).IsTrue();
    }

    /// <summary>A payload exactly at the limit survives the journal and recovery with its expiration envelope.</summary>
    /// <remarks>Give the isolated RF3 write priority over this 512 MiB recovery to limit disk contention during forwarding.</remarks>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [NotInParallel]
    [ExecutionPriority(Priority.Low)]
    public async Task RecoversMaximumSingleCopyValue(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("maximum-single-copy");
        var persistence = new IntegrationStartOptions
        {
            UsePersistence = true,
            CleanTestDir = false,
            PersistenceOptions = new PersistenceOptions { DataDir = directory },
        };
        await using var cluster = await StartClusterAsync(NodeA, persistence, cancellationToken);
        using var channel = CreateBinaryChannel(cluster[NodeA].Uri);
        var client = new CacheWireClient(channel);
        const byte first = 7;
        const byte last = 42;
        var prefixBytes = new GetDistributedAsyncResponse { Found = true }.CalculateSize();
        var buffer = new byte[prefixBytes + Frames.MaxValueBytes];
        var data = buffer.AsMemory(prefixBytes);
        data.Span[0] = first;
        data.Span[^1] = last;
        const string key = "maximum-single-copy";
        _ = await client.SetDistributedAsync(
            new SetDistributedAsyncRequest
            {
                CacheName = CacheName,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Value = data,
                TtlTicks = TimeSpan.FromMinutes(5).Ticks,
            },
            cancellationToken: cancellationToken);

        // Erase the request before reusing its storage for the complete reply, including the Found flag.
        buffer.AsSpan().Fill(byte.MaxValue);
        var restarted = await cluster.RestartNodeAsync(NodeA, cancellationToken: cancellationToken);
        using var recoveryChannel = CreateBinaryChannel(restarted.Uri);
        var recoveryClient = new CacheWireClient(recoveryChannel);
        var result = await recoveryClient.GetDistributedIntoAsync(new GetDistributedAsyncRequest { CacheName = CacheName, Key = key }, buffer, cancellationToken);
        _ = await Assert.That(result.Found).IsTrue();
        _ = await Assert.That(result.Value.Length).IsEqualTo(Frames.MaxValueBytes);
        _ = await Assert.That(result.Value.Span[0]).IsEqualTo(first);
        _ = await Assert.That(result.Value.Span[^1]).IsEqualTo(last);
        _ = await Assert.That(result.Value.Span[1..^1].IndexOfAnyExcept(byte.MinValue)).IsEqualTo(-1);
        _ = await Assert.That(result.Value.Span == data.Span).IsTrue();
    }

    /// <summary>The ingress server answers an oversized header without waiting for the value.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RejectsOversizedHeaderBeforeReadingValue(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(NodeA, cancellationToken: cancellationToken);
        using var channel = CreateBinaryChannel(cluster[NodeA].Uri);
        var refusal = await channel.ReadWriteHeaderRejectionAsync(BinaryOperation.SetEntry, Frames.MaxValueBytes + 1, cancellationToken);

        _ = await Assert.That(refusal?.StatusCode).IsEqualTo(FrameStatus.ResourceExhausted);
        _ = await Assert.That(refusal!.Error.Detail).Contains("536870912", StringComparison.Ordinal);
    }
}
