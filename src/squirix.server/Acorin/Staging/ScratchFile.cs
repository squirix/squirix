using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;

namespace Squirix.Server.Acorin.Staging;

/// <summary>Opens private files and flushes directory entries for Acorin.</summary>
internal static class ScratchFile
{
    private const UnixFileMode PrivateFileMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
    private const int DarwinCloseOnExec = 0x1000000;

    private const int FreeBsdCloseOnExec = 0x00100000;

    /// <summary>O_CLOEXEC flag values per supported Unix ABI (stable kernel constants from fcntl.h), OR'd with O_RDONLY (0).</summary>
    private const int LinuxCloseOnExec = 0x80000;

    internal static byte[] EncodeUnixPath(string path)
    {
        var bytes = GC.AllocateUninitializedArray<byte>(checked(Encoding.UTF8.GetByteCount(path) + 1));
        var written = Encoding.UTF8.GetBytes(path, bytes);
        bytes[written] = 0;
        return bytes;
    }

    /// <summary>
    /// Flushes the parent directory of <paramref name="filePath" /> so a recent directory-entry change
    /// (create, rename, or delete) survives a crash.
    /// </summary>
    /// <param name="filePath">Path of the file whose parent directory must be flushed.</param>
    /// <remarks>
    /// On Unix, opens the parent directory and calls <c language="csharp">fsync(2)</c> to guarantee directory-entry durability.
    /// On Windows, this is a no-op: Microsoft does not document <c language="csharp">FlushFileBuffers</c> as a
    /// directory-entry durability primitive, and NTFS metadata journaling provides implicit directory-entry
    /// durability without an explicit flush. This matches upstream SQLite behavior (<c language="csharp">os_win.c</c>),
    /// which never fsyncs directories on Windows.
    /// </remarks>
    /// <exception cref="IOException">Thrown when the Unix directory descriptor cannot be opened or flushed.</exception>
    internal static void FlushDirectoryEntry(string filePath)
    {
        if (OperatingSystem.IsWindows())
            return;

        var directory = Path.GetDirectoryName(filePath);
        if (string.IsNullOrEmpty(directory))
            return;

        using var handle = OpenDirectoryForFlush(directory);
        RandomAccess.FlushToDisk(handle);
    }

    /// <summary>Opens a persistence file, creating it when missing, and restricts it to the owner on Unix.</summary>
    /// <param name="path">The file path.</param>
    /// <param name="mode">How the operating system opens or creates the file.</param>
    /// <param name="access">The access to the file.</param>
    /// <param name="share">How other handles may share the file.</param>
    /// <param name="options">Additional file options.</param>
    /// <returns>The open handle; the caller owns it.</returns>
    /// <remarks>
    /// <see cref="File.OpenHandle(string, FileMode, FileAccess, FileShare, FileOptions, long)" /> has no create mode, so the mode is read from the handle right after the open
    /// and set only when it differs from <see cref="PrivateFileMode" />. A file that already existed is tightened too.
    /// A file created here has the process umask mode until then. The data directory is owner-only once the startup tightening has run, but <c language="csharp">node.lock</c>
    /// is opened before it, so in a directory that already existed loose that one file is briefly reachable.
    /// The file system must support Unix permissions; one that refuses the change (some network and FAT-style mounts) fails the open.
    /// Windows keeps the inherited access rules.
    /// </remarks>
    /// <exception cref="IOException">Thrown when the file cannot be opened, or when its mode cannot be set.</exception>
    internal static SafeFileHandle OpenPrivate(string path, FileMode mode, FileAccess access, FileShare share = FileShare.Read, FileOptions options = FileOptions.None)
    {
        var handle = File.OpenHandle(path, mode, access, share, options);
        if (OperatingSystem.IsWindows())
            return handle;

        try
        {
            if (File.GetUnixFileMode(handle) != PrivateFileMode)
                File.SetUnixFileMode(handle, PrivateFileMode);

            return handle;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            handle.Dispose();
            throw new IOException($"Cannot restrict '{path}' to its owner: {ex.Message} The file system holding the data directory must support Unix file permissions.", ex);
        }
        catch
        {
            handle.Dispose();
            throw;
        }
    }

    /// <summary>Returns the platform-specific <c language="csharp">O_CLOEXEC</c> flag so the directory descriptor is closed on exec.</summary>
    /// <remarks>
    /// Unknown Unix platforms return <c language="csharp">0</c> (no close-on-exec), preserving the previous behavior rather than
    /// risking an invalid flag. This path only runs on Unix; <see cref="FlushDirectoryEntry" /> no-ops on Windows.
    /// </remarks>
    private static int CloseOnExecFlag()
    {
        var isApple = OperatingSystem.IsMacOS() || OperatingSystem.IsMacCatalyst();
        return true switch
        {
            _ when OperatingSystem.IsLinux() => LinuxCloseOnExec,
            _ when isApple => DarwinCloseOnExec,
            _ when OperatingSystem.IsFreeBSD() => FreeBsdCloseOnExec,
            _ => 0,
        };
    }

    private static SafeFileHandle OpenDirectoryForFlush(string directory)
    {
        // EINTR (interrupted system call) is 4 on Linux, macOS, and the *BSD family.
        // This path only runs on Unix, where open(2) can be interrupted by a signal.
        const int eintr = 4;
        var pathBytes = EncodeUnixPath(directory);

        for (var attempt = 0; attempt < 5; attempt++)
        {
            var descriptor = NativeMethods.OpenDirectoryDescriptor(pathBytes, CloseOnExecFlag());
            if (descriptor >= 0)
                return new SafeFileHandle(new nint(descriptor), true);

            // A system call interrupted by a signal must be retried; any other failure is surfaced as-is via the existing IOException below.
            if (Marshal.GetLastPInvokeError() != eintr)
                break;
        }

        throw new IOException($"Failed to open directory '{directory}' for flushing; errno={Marshal.GetLastPInvokeError()}.");
    }
}
