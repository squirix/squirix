using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.UnitTests.Support;

internal static class SessionWal
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);
    private static readonly CacheKey A = CacheKey.Default("a");
    private static readonly CacheKey B = CacheKey.Default("b");

    internal static async Task InterruptAsync(string data, IJournalSegmentWriter file, Action arm, CancellationToken token)
    {
        var scratch = Directory.CreateDirectory(Path.Join(data, "scratch")).FullName;
        await using var journal = await StallableJournal.CreateAsync(scratch, true, token);
        var memory = TestCache.Create<string>(TimeProvider.System);
        var window = new WalApplyWindow(2, 0);
        var queue = new WalReadyQueue(2, 2, 65536, 65536, 8192, TimeProvider.System, window);
        var cache = CreateCache(journal, memory, queue, out _);
        using var owner = new WalGroupWriter(queue, file, _ => JournalPaths.BuildSegmentPath(data, 1), new WalFlushWindow(2, 4096));
        var anchor = SetAsync(cache, CacheKey.Default("anchor"), "ack", new CacheRequestContext { Path = "set" }, token);
        _ = owner.Step();
        await anchor.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(1UL);

        using var head = new SessionWrite(Task.CompletedTask, 1) { PlainSet = A };
        using var tail = new SessionWrite(head.Submitted.Task, 1, head.Submitted) { PlainSet = B };
        var first = SetAsync(cache, A, "first", new CacheRequestContext { Path = "set", Write = head }, token);
        await tail.WaitForPrefixAsync(first, B, token).AsTask().WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(tail.SessionOrder?.Lane).IsEqualTo(1);
        var second = SetAsync(cache, B, "second", new CacheRequestContext { Path = "set", Write = tail }, token);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(2);
        _ = await Assert.That(first.IsCompleted || second.IsCompleted).IsFalse();
        arm();
        _ = owner.Step();
        await Task.WhenAll(first, second).WaitAsync(Bound, TimeProvider.System, token);
    }

    internal static JournalLoggingCacheDecorator<string> CreateCache(
        StallableJournal journal, ICacheOwner<string> memory, WalReadyQueue queue, out DurableMutationExecutor executor)
    {
        executor = new DurableMutationExecutor(journal.Journal, NullLogger<DurableMutationExecutor>.Instance)
        {
            Wal = new WalMutationRoute(queue, static key => key == A ? 1 : 0),
        };
        return new JournalLoggingCacheDecorator<string>(new RequestCacheAdapter<string>(memory), executor, TimeProvider.System, memory.RawReader)
        {
            CombineLocalWrites = true,
        };
    }

    internal static Task SetAsync(JournalLoggingCacheDecorator<string> cache, CacheKey key, string value, CacheRequestContext context, CancellationToken token) =>
        cache.SetEntryAsync(string.Empty, key, new NodeCacheEntry<string>(value), token, context).AsTask();
}
