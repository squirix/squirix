using System;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Transport;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests.Cluster;

/// <summary>Checks progress on a connection while user code holds a reply continuation.</summary>
public sealed class BlockedReplyTests
{
    /// <summary>Delivers another reply through the same connection before the first caller resumes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public Task BlockedCallerAllowsAnotherReply(CancellationToken cancellationToken) =>
        AsyncBinaryCompletionTests.WithPeerAsync(CheckDeliveryAsync, cancellationToken);

    /// <summary>Completes every registered read before the next pipeline sends any traffic.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public Task PipelinedReadsDrainBeforeNextBurst(CancellationToken cancellationToken) =>
        AsyncBinaryCompletionTests.WithPeerAsync(DrainReadBurstsAsync, cancellationToken);

    private static async Task DrainReadBurstsAsync(BinaryCacheClient client, SslStream stream, CancellationToken token)
    {
        const int depth = 16;
        var ids = new int[depth];
        var reads = new Task<GetValueAsyncResponse>[depth];
        var responses = new GetValueAsyncResponse[depth];
        var request = new GetValueAsyncRequest { CacheName = "items", Key = "key" };
        var options = new BinaryCallOptions(DateTime.UtcNow.AddMinutes(1), CancellationToken.None, CancellationToken.None);
        for (var i = 0; i < depth; i++)
            responses[i] = new GetValueAsyncResponse { Found = true, Value = new CacheValue { StringValue = new string("abcdefghijklmnop"[i], 4096) } };

        for (var burst = 0; burst < 16; burst++)
        {
            for (var i = 0; i < depth; i++)
                reads[i] = ObserveReadAsync(client.GetValueAsync(request, in options));
            for (var i = 0; i < depth; i++)
                ids[i] = await AsyncBinaryCompletionTests.ReadRequestAsync(stream, BinaryOperation.GetValue, request, token);
            for (var i = depth - 1; i >= 0; i--)
                await AsyncBinaryCompletionTests.ReplyAsync(stream, ids[i], responses[i], token);

            var completed = await Task.WhenAll(reads).WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            for (var i = 0; i < depth; i++)
                _ = await Assert.That(completed[i].Value?.StringValue).IsEqualTo(responses[i].Value?.StringValue);
        }

        return;

        static async Task<GetValueAsyncResponse> ObserveReadAsync(ValueTask<GetValueAsyncResponse> read)
        {
            return await read.ConfigureAwait(false);
        }
    }

    private static async Task CheckDeliveryAsync(BinaryCacheClient client, SslStream peer, CancellationToken token)
    {
        var options = new BinaryCallOptions(DateTime.UtcNow.AddMinutes(1), token, token);
        var first = new RemoveAsyncRequest { CacheName = "items", Key = "first" };
        var second = new RemoveAsyncRequest { CacheName = "items", Key = "second" };
        var firstReply = client.RemoveAsync(first, in options);
        var secondReply = client.RemoveAsync(second, in options).AsTask();
        var firstId = await AsyncBinaryCompletionTests.ReadRequestAsync(peer, BinaryOperation.Remove, first, token);
        var secondId = await AsyncBinaryCompletionTests.ReadRequestAsync(peer, BinaryOperation.Remove, second, token);
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocked = ObserveAsync(firstReply, entered, release.Wait, token);
        try
        {
            await AsyncBinaryCompletionTests.ReplyAsync(peer, firstId, new RemoveAsyncResponse { Removed = true }, token);
            await entered.Task.WaitAsync(token);
            await AsyncBinaryCompletionTests.ReplyAsync(peer, secondId, new RemoveAsyncResponse { Removed = false }, token);
            _ = await Assert.That((await secondReply.WaitAsync(token)).Removed).IsFalse();
        }
        finally
        {
            release.Set();
            await blocked;
        }
    }

    private static async Task ObserveAsync(ValueTask<RemoveAsyncResponse> reply, TaskCompletionSource entered, Action<CancellationToken> wait, CancellationToken token)
    {
        var result = await reply.ConfigureAwait(false);
        entered.SetResult();
        wait(token);
        _ = await Assert.That(result.Removed).IsTrue();
    }
}
