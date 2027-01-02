using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks disposable extent writeback across flush, mirror reuse and shutdown.</summary>
public sealed class ExtentLogTests
{
    private const int ExtentBytes = 4 << 20;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    /// <summary>Closing a retired log waits for issued writes before reclaiming its files.</summary>
    [Test]
    public async Task CloseDrainsFlushBeforeDeletingExtents()
    {
        using var folder = new TempDirectory("acorin");
        using var release = new ManualResetEventSlim();
        var flushing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stem = Path.Join(folder, "cache");
        var deleted = 0;
        using var writer = new ExtentLog.Writer();
        using var log = new ExtentLog(
            stem,
            0,
            writer,
            () =>
            {
                flushing.SetResult();
                WaitForRelease(release);
            });

        log.Write(0, new byte[ExtentBytes + 1]);
        var close = Task.CompletedTask;
        try
        {
            await flushing.Task.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            close = Task.Factory.StartNew(
                () =>
                {
                    closing.SetResult();
                    log.Close(
                        true,
                        path =>
                        {
                            File.Delete(path);
                            _ = Interlocked.Increment(ref deleted);
                        });
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);

            await closing.Task.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            _ = await Assert.That(Volatile.Read(ref deleted)).IsEqualTo(0);
        }
        finally
        {
            release.Set();
            await close.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
        }

        _ = await Assert.That(deleted).IsEqualTo(2);
        _ = await Assert.That(Directory.GetFiles(folder).Length).IsEqualTo(0);
    }

    /// <summary>Physical exhaustion after a write rewinds the unpublished suffix and allows retry.</summary>
    /// <param name="failedWrite">Which chunk writes bytes before receiving the injected exhaustion error.</param>
    /// <param name="split">Whether to append a prefix and payload together.</param>
    [Test]
    [Arguments(1, false)]
    [Arguments(2, false)]
    [Arguments(1, true)]
    [Arguments(2, true)]
    [Arguments(3, true)]
    public async Task DiskFullPreservesTailAndAllowsRetry(int failedWrite, bool split)
    {
        using var folder = new TempDirectory("acorin");
        using var writer = new ExtentLog.Writer();
        using var log = new ExtentLog(Path.Join(folder, "cache"), 0, writer);
        log.Write(0, "before"u8);
        var writes = 0;
        log.AfterExtentWrite = () =>
        {
            if (++writes != failedWrite)
                return;
            var space = OperatingSystem.IsWindows() ? ScratchCapacityException.WindowsDiskFull : ScratchCapacityException.UnixNoSpace;
            throw new IOException("Injected full scratch volume.", space);
        };

        _ = NodeExceptionAssert.For<ScratchCapacityException>().Throws((log, split), static state =>
            state.log.Write(6, new byte[ExtentBytes], state.split ? "prefix"u8 : default));
        _ = await Assert.That(ReadsExpected(log, 0, "before"u8)).IsTrue();
        _ = await Assert.That(Directory.GetFiles(folder).Length).IsEqualTo(1);
        _ = NodeExceptionAssert.For<EndOfStreamException>().Throws(log, static extentLog => extentLog.ReadExactly(6, stackalloc byte[1]));
        log.AfterExtentWrite = null;
        log.Write(6, "after"u8, split ? "prefix"u8 : default);
        Sync(log);
        _ = await Assert.That(ReadsExpected(log, 0, split ? "beforeprefixafter"u8 : "beforeafter"u8)).IsTrue();
    }

    /// <summary>Flush failure reaches sync, subsequent writes and shutdown while files are reclaimed.</summary>
    [Test]
    public async Task FlushFailureReachesSyncAndShutdown()
    {
        using var folder = new TempDirectory("acorin");
        using var writer = new ExtentLog.Writer();
        _ = NodeExceptionAssert.For<IOException>().Throws(
            (Directory: (string)folder, Writer: writer),
            static state =>
            {
                using var log = new ExtentLog(Path.Join(state.Directory, "cache"), 0, state.Writer, static () => throw new IOException("Injected extent flush failure."));
                log.Write(0, new byte[ExtentBytes]);
                _ = NodeExceptionAssert.For<IOException>().Throws(log, static extentLog => Sync(extentLog));
                _ = NodeExceptionAssert.For<IOException>().Throws(log, static extentLog => extentLog.Write(ExtentBytes, "x"u8));
            });

        _ = await Assert.That(Directory.GetFiles(folder).Length).IsEqualTo(0);
    }

    /// <summary>Sync drains the queued full extent, flushes the partial extent and leaves it appendable.</summary>
    [Test]
    public async Task SyncDrainsFullAndPartialExtents()
    {
        using var folder = new TempDirectory("acorin");
        using var releaseFullFlush = new ManualResetEventSlim();
        using var releasePartialFlush = new ManualResetEventSlim();
        var fullFlushing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var partialFlushing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var flushes = 0;
        using var writer = new ExtentLog.Writer();
        using var log = new ExtentLog(
            Path.Join(folder, "cache"),
            128,
            writer,
            () =>
            {
                var flush = Interlocked.Increment(ref flushes);
                if (flush == 1)
                {
                    fullFlushing.SetResult();
                    WaitForRelease(releaseFullFlush);
                }
                else if (flush == 2)
                {
                    partialFlushing.SetResult();
                    WaitForRelease(releasePartialFlush);
                }
            });

        var first = new byte[ExtentBytes];
        "ab"u8.CopyTo(first.AsSpan(first.Length - 2));
        log.Write(128, first);
        var sync = Task.CompletedTask;
        try
        {
            await fullFlushing.Task.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            log.Write(128 + ExtentBytes, "cd"u8);
            sync = Task.Factory.StartNew(() => Sync(log), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            _ = await Assert.That(ReadsExpected(log, 128 + ExtentBytes - 2, "abcd"u8)).IsTrue();
            _ = await Assert.That(partialFlushing.Task.IsCompleted).IsFalse();

            releaseFullFlush.Set();
            await partialFlushing.Task.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            _ = await Assert.That(sync.IsCompleted).IsFalse();
        }
        finally
        {
            releaseFullFlush.Set();
            releasePartialFlush.Set();
            await sync.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
        }

        await VerifyReusedMirrorAsync(log);
    }

    private static bool ReadsExpected(ExtentLog log, long position, ReadOnlySpan<byte> expected)
    {
        Span<byte> bytes = stackalloc byte[expected.Length];
        log.ReadExactly(position, bytes);
        return bytes.SequenceEqual(expected);
    }

    private static void Sync(ExtentLog log)
    {
        var interrupted = false;
        log.Sync(ref interrupted);
    }

    private static async Task VerifyReusedMirrorAsync(ExtentLog log)
    {
        var tail = new byte[ExtentBytes - 2];
        "ef"u8.CopyTo(tail.AsSpan(tail.Length - 2));
        log.Write(128 + ExtentBytes + 2, tail);
        log.Write(128 + (2L * ExtentBytes), "gh"u8);
        Sync(log);
        _ = await Assert.That(ReadsExpected(log, 128 + (2L * ExtentBytes) - 2, "efgh"u8)).IsTrue();
    }

    private static void WaitForRelease(ManualResetEventSlim gate)
    {
        if (!gate.Wait(Timeout, CancellationToken.None))
            throw new TimeoutException("Timed out waiting to release extent flush.");
    }
}
