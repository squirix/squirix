using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests;

/// <summary>Tests for <see cref="FileEx" /> directory flush helpers.</summary>
[Immutable]
public sealed class FileExTests : ServerUnitTestBase
{
    /// <summary>FlushDirectoryEntry succeeds on an existing file and flushes the parent directory.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FlushDirectoryEntrySucceedsForFile(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-fileex-flush");
        var filePath = Path.Join(dir, "test.bin");
        await File.WriteAllBytesAsync(filePath, ReadOnlyMemory<byte>.Of(1, 2, 3), cancellationToken);

        FileEx.FlushDirectoryEntry(filePath);

        _ = await Assert.That(File.Exists(filePath)).IsTrue();
    }

    /// <summary>On Unix, FlushDirectoryEntry surfaces a failure to open the directory instead of ignoring it.</summary>
    [Test]
    public async Task FlushDirectoryEntryFailsWithoutDirectory()
    {
        if (OperatingSystem.IsWindows())
            return;

        using var dir = new TempDirectory("squirix-fileex-flush-missing");
        var filePath = Path.Join(dir, "missing-directory", "test.bin");

        _ = NodeExceptionAssert.For<IOException>().ThrowsAny(filePath, static value => FileEx.FlushDirectoryEntry(value));

        _ = await Assert.That(Directory.Exists(Path.GetDirectoryName(filePath))).IsFalse();
    }

    /// <summary>PublishFile refuses an existing final without waiting and leaves temp and final untouched.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishFileRefusesExistingFinal(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-fileex-existing-final");
        var tempPath = Path.Join(dir, "temp.bin");
        var finalPath = Path.Join(dir, "final.bin");
        await File.WriteAllBytesAsync(finalPath, ReadOnlyMemory<byte>.Of(1, 2), cancellationToken);
        await File.WriteAllBytesAsync(tempPath, ReadOnlyMemory<byte>.Of(3, 4), cancellationToken);
        var clock = new DueTimerClock(FileEx.PublishRetryDelay);
        var publish = StartPublishAsync(tempPath, finalPath, clock, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAnyAsync<IOException>(publish, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(clock.TimerCreated.CurrentCount).IsEqualTo(0);
        var finalBytes = await File.ReadAllBytesAsync(finalPath, cancellationToken);
        await SequenceAssert.EqualAsync<byte>([1, 2], finalBytes);
        var tempBytes = await File.ReadAllBytesAsync(tempPath, cancellationToken);
        await SequenceAssert.EqualAsync<byte>([3, 4], tempBytes);
    }

    /// <summary>PublishFile surfaces a missing temp file immediately without waiting.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishFileDoesNotRetryMissingTemp(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-fileex-missing-temp");
        var tempPath = Path.Join(dir, "temp.bin");
        var finalPath = Path.Join(dir, "final.bin");
        var clock = new DueTimerClock(FileEx.PublishRetryDelay);
        var publish = StartPublishAsync(tempPath, finalPath, clock, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAnyAsync<IOException>(publish, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(clock.TimerCreated.CurrentCount).IsEqualTo(0);
    }

    /// <summary>PublishFile gives up after the bounded number of attempts, keeps the temp, and creates no final.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishFileFailsAfterBoundedRetries(CancellationToken cancellationToken)
    {
        if (!OperatingSystem.IsWindows())
            return;

        using var dir = new TempDirectory("squirix-fileex-bounded");
        var tempPath = Path.Join(dir, "temp.bin");
        var finalPath = Path.Join(dir, "final.bin");
        await File.WriteAllBytesAsync(tempPath, ReadOnlyMemory<byte>.Of(3, 4), cancellationToken);
        using var holder = File.OpenHandle(tempPath);
        var clock = new DueTimerClock(FileEx.PublishRetryDelay);
        var publish = StartPublishAsync(tempPath, finalPath, clock, cancellationToken);

        for (var i = 0; i < FileEx.PublishAttempts - 1 && !publish.IsCompleted; i++)
        {
            if (ReferenceEquals(await Task.WhenAny(publish, clock.TimerCreated.WaitAsync(cancellationToken)), publish))
                break;

            clock.Advance(FileEx.PublishRetryDelay);
        }

        var exception = await NodeAsyncAssert.ThrowsAsync<IOException>(publish, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(exception.HResult == -2147024864).IsTrue();
        _ = await Assert.That(exception.Message).Contains($"pid {Environment.ProcessId}");
        var inner = await Assert.That(exception.InnerException).IsTypeOf<IOException>();
        _ = await Assert.That(inner!.HResult).IsEqualTo(exception.HResult);
        _ = await Assert.That(clock.TimerCreated.CurrentCount).IsEqualTo(0);
        _ = await Assert.That(File.Exists(tempPath)).IsTrue();
        _ = await Assert.That(File.Exists(finalPath)).IsFalse();
    }

    /// <summary>A checkpoint keeps the existing temp file untouched while another Windows handle has it open.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CheckpointOpenWaitsForSharingViolation(CancellationToken cancellationToken)
    {
        if (!OperatingSystem.IsWindows())
            return;

        using var dir = new TempDirectory("squirix-fileex-checkpoint");
        var path = Path.Join(dir, "checkpoint.tmp");
        await File.WriteAllBytesAsync(path, ReadOnlyMemory<byte>.Of(1, 2, 3), cancellationToken);
        using var holder = File.OpenHandle(path);
        var clock = new DueTimerClock(FileEx.PublishRetryDelay);
        var opening = FileEx.OpenCheckpointTempAsync(path, clock, cancellationToken).AsTask();
        _ = await Assert.That(opening.IsCompleted).IsFalse();
        _ = await Assert.That(RandomAccess.GetLength(holder)).IsEqualTo(3L);
        await clock.TimerCreated.WaitAsync(cancellationToken);
        holder.Dispose();
        clock.Advance(FileEx.PublishRetryDelay);

        using var opened = await opening.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        _ = await Assert.That(RandomAccess.GetLength(opened)).IsEqualTo(0L);
    }

    /// <summary>PublishFile moves a temp file to its final location and flushes the directory.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishFileMovesAndFlushes(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-fileex-publish");
        var tempPath = Path.Join(dir, "temp.bin");
        var finalPath = Path.Join(dir, "final.bin");
        await File.WriteAllBytesAsync(tempPath, ReadOnlyMemory<byte>.Of(7, 8, 9), cancellationToken);

        var result = FileEx.PublishFile(tempPath, finalPath, TimeProvider.System);

        _ = await Assert.That(result.Attempts).IsEqualTo(1);
        _ = await Assert.That(result.Holders).IsNull();
        _ = await Assert.That(File.Exists(tempPath)).IsFalse();
        _ = await Assert.That(File.Exists(finalPath)).IsTrue();
        var finalBytes = await File.ReadAllBytesAsync(finalPath, cancellationToken);
        await SequenceAssert.EqualAsync<byte>([7, 8, 9], finalBytes);
    }

    /// <summary>PublishFile waits out a transient Windows sharing violation and then publishes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishFileWaitsOutSharingViolation(CancellationToken cancellationToken)
    {
        if (!OperatingSystem.IsWindows())
            return;

        using var dir = new TempDirectory("squirix-fileex-sharing");
        var tempPath = Path.Join(dir, "temp.bin");
        var finalPath = Path.Join(dir, "final.bin");
        await File.WriteAllBytesAsync(tempPath, ReadOnlyMemory<byte>.Of(3, 4), cancellationToken);
        var holder = File.OpenHandle(tempPath);
        try
        {
            var clock = new DueTimerClock(FileEx.PublishRetryDelay);
            var publish = StartPublishAsync(tempPath, finalPath, clock, cancellationToken);
            if (ReferenceEquals(await Task.WhenAny(publish, clock.TimerCreated.WaitAsync(cancellationToken)), publish))
            {
                _ = await publish;
                Assert.Fail("Publish completed without waiting for a retry.");
            }

            holder.Dispose();
            clock.Advance(FileEx.PublishRetryDelay);

            var result = await publish;

            _ = await Assert.That(result.Attempts).IsEqualTo(2);
            _ = await Assert.That(result.Holders).Contains($"pid {Environment.ProcessId}");
        }
        finally
        {
            holder.Dispose();
        }

        _ = await Assert.That(File.Exists(tempPath)).IsFalse();
        var finalBytes = await File.ReadAllBytesAsync(finalPath, cancellationToken);
        await SequenceAssert.EqualAsync<byte>([3, 4], finalBytes);
    }

    private static Task<PublishResult> StartPublishAsync(string tempPath, string finalPath, TimeProvider clock, CancellationToken cancellationToken)
    {
        return Task.Factory.StartNew(
            static state => state is PublishRequest request
                ? FileEx.PublishFile(request.TempPath, request.FinalPath, request.Clock)
                : throw new InvalidOperationException("Unexpected publish state."),
            new PublishRequest(tempPath, finalPath, clock),
            cancellationToken,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
    }

    private sealed record PublishRequest(string TempPath, string FinalPath, TimeProvider Clock);
}
