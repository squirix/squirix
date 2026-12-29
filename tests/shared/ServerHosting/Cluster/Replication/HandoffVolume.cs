using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>Detaches only the stopped voter's test volume before recovery proceeds.</summary>
internal static class HandoffVolume
{
    /// <summary>Windows ERROR_SHARING_VIOLATION (0x80070020).</summary>
    private const int SharingViolation = -2147024864;

    internal static async Task DamageParkedJournalAsync(string root, Guid cluster, string group, CancellationToken token)
    {
        using var lease = await LockStoppedVolumeAsync(root, token);
        var volume = RangeVolume.Preflight(root, cluster);

        // Acquire both slots before changing either. Only the open may be retried, never the header flip.
        using var first = await OpenSlotAsync(GroupStoragePaths.GetLogSlotPath(volume, group, 0), token);
        using var second = await OpenSlotAsync(GroupStoragePaths.GetLogSlotPath(volume, group, 1), token);
        token.ThrowIfCancellationRequested();
        var damaged = DamageHeader(first);
        damaged |= DamageHeader(second);
        if (!damaged)
            throw new InvalidDataException("No sealed journal was found on the stopped test voter.");
    }

    internal static async Task LoseVolumeAsync(TempDirectory directory, ClusterNode[] nodes, Uri stopped, CancellationToken token)
    {
        // This scenario loses the entire disk. Unlike journal recovery, it needs no parked copy.
        var volume = StoppedVolume(directory, nodes, stopped);
        using var lease = await LockStoppedVolumeAsync(volume, token);
        token.ThrowIfCancellationRequested();
        Directory.Delete(volume, true);
        _ = await Assert.That(Directory.Exists(volume)).IsFalse();
    }

    internal static async Task<string> ParkVolumeAsync(TempDirectory directory, ClusterNode[] nodes, Uri stopped, CancellationToken token)
    {
        var source = StoppedVolume(directory, nodes, stopped);
        using var lease = await LockStoppedVolumeAsync(source, token);
        token.ThrowIfCancellationRequested();
        var destination = Path.Join(directory, "unavailable-target");
        if (Directory.Exists(destination))
            throw new IOException("The parked test volume already exists.");

        // Keep the original lock path reserved throughout all nested moves, including sharing retries.
        await MoveContentsAsync(source, destination, token, true);
        return destination;
    }

    private static bool DamageHeader(SafeFileHandle? journal)
    {
        Span<byte> header = stackalloc byte[1];
        if (journal == null || RandomAccess.Read(journal, header, 0) != 1)
            return false;

        header[0] ^= 0xff;
        RandomAccess.Write(journal, header, 0);
        return true;
    }

    private static ValueTask<SafeFileHandle> LockStoppedVolumeAsync(string source, CancellationToken token) =>
        OpenStoppedFileAsync(Path.Join(source, DataDirectoryLock.LockFileName), FileShare.Delete, token);

    private static async Task MoveContentsAsync(string source, string destination, CancellationToken token, bool root = false)
    {
        // Windows can deny renaming a parent even when an open child permits its own rename.
        // Move the actual files without copying or overwriting. A nonempty source must fail.
        _ = Directory.CreateDirectory(destination);
        foreach (var entry in new DirectoryInfo(source).GetFileSystemInfos())
        {
            if (entry.Attributes.HasFlag(FileAttributes.ReparsePoint))
                throw new IOException($"Unexpected link in test volume: {entry.FullName}");

            if (root && string.Equals(entry.Name, DataDirectoryLock.LockFileName, OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
                continue;

            var target = Path.Join(destination, entry.Name);
            if (entry is DirectoryInfo)
                await MoveContentsAsync(entry.FullName, target, token);
            else
                await MoveFileAsync(entry.FullName, target, token);
        }

        if (root)
            await MoveFileAsync(Path.Join(source, DataDirectoryLock.LockFileName), Path.Join(destination, DataDirectoryLock.LockFileName), token);

        Directory.Delete(source);
    }

    private static async ValueTask MoveFileAsync(string source, string destination, CancellationToken token)
    {
        try
        {
            _ = await WithSharingRetryAsync(
                source,
                destination,
                static (path, target) =>
                {
                    File.Move(path, target);
                    return true;
                },
                token);
        }
        catch (IOException error) when (OperatingSystem.IsWindows())
        {
            var detail = error.HResult == SharingViolation
                ? error.Message
                : $"Source holders: {FileHolderDiagnostics.DescribeHolders(source) ?? FileEx.UnknownHolders}. Test PID: {Environment.ProcessId}.";
            throw new IOException($"ParkVolume failed moving '{source}' to '{destination}' (0x{error.HResult:X8}). {detail}", error) { HResult = error.HResult };
        }
    }

    private static async Task<SafeFileHandle?> OpenSlotAsync(string path, CancellationToken token)
    {
        try
        {
            return await OpenStoppedFileAsync(path, FileShare.None, token);
        }
        catch (FileNotFoundException)
        {
            return null;
        }
    }

    private static ValueTask<SafeFileHandle> OpenStoppedFileAsync(string path, FileShare share, CancellationToken token) =>
        WithSharingRetryAsync(path, share, static (file, sharing) => File.OpenHandle(file, FileMode.Open, FileAccess.ReadWrite, sharing), token);

    private static async ValueTask<TResult> WithSharingRetryAsync<TState, TResult>(
        string path,
        TState state,
        Func<string, TState, TResult> operation,
        CancellationToken token)
    {
        string? first = null;
        var attempt = 1;
        while (true)
        {
            token.ThrowIfCancellationRequested();
            try
            {
                return operation(path, state);
            }
            catch (FileNotFoundException missing) when (first != null)
            {
                throw new IOException($"Previously locked file '{path}' disappeared. First holders: {first}.", missing);
            }
            catch (IOException error) when (OperatingSystem.IsWindows() && error.HResult == SharingViolation)
            {
                if (first == null)
                {
                    first = FileHolderDiagnostics.DescribeHolders(path) ?? FileEx.UnknownHolders;
                    TestContext.GetRequiredCurrent().Output.WriteLine($"Stopped volume file '{path}' busy. Holders: {first}. Test PID: {Environment.ProcessId}.");
                }

                if (attempt >= FileEx.PublishAttempts)
                {
                    var last = FileHolderDiagnostics.DescribeHolders(path) ?? FileEx.UnknownHolders;
                    var message = $"File '{path}' still busy after {attempt} attempts. First holders: {first}. Last holders: {last}. Test PID: {Environment.ProcessId}.";
                    throw new IOException(message, error) { HResult = error.HResult };
                }

                attempt++;
                await Task.Delay(FileEx.PublishRetryDelay, TimeProvider.System, token);
            }
        }
    }

    private static string StoppedVolume(TempDirectory directory, ClusterNode[] nodes, Uri stopped)
    {
        var index = Array.FindIndex(nodes, node => node.Uri == stopped);
        return index >= 0 && string.Equals(nodes[index].NodeId, $"n{index + 1}", StringComparison.Ordinal)
            ? Path.Join(directory, nodes[index].NodeId)
            : throw new InvalidOperationException("The stopped target is absent from the test cluster.");
    }
}
