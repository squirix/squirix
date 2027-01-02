using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Microsoft.Win32.SafeHandles;

namespace Squirix.Server.Acorin.Staging;

/// <summary>Native method declarations used by the Acorin cache engine.</summary>
internal static partial class NativeMethods
{
    internal const string Lz4LibraryName = "liblz4.so.1";
    private const string Kernel32LibraryName = "kernel32.dll";

    private const string LibcLibraryName = "libc";

    /// <summary>Compresses a buffer with LZ4.</summary>
    /// <param name="src">The source buffer.</param>
    /// <param name="dst">The destination buffer.</param>
    /// <param name="length">The number of source bytes.</param>
    /// <param name="capacity">The destination capacity.</param>
    /// <returns>The compressed size, or a non-positive value on failure.</returns>
    [SupportedOSPlatform("linux")]
    [LibraryImport(Lz4LibraryName, EntryPoint = "LZ4_compress_default")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int Lz4Compress(in byte src, ref byte dst, int length, int capacity);

    /// <summary>Decompresses an LZ4 buffer.</summary>
    /// <param name="src">The compressed source buffer.</param>
    /// <param name="dst">The destination buffer.</param>
    /// <param name="length">The number of compressed bytes.</param>
    /// <param name="capacity">The destination capacity.</param>
    /// <returns>The decompressed size, or a non-positive value on failure.</returns>
    [SupportedOSPlatform("linux")]
    [LibraryImport(Lz4LibraryName, EntryPoint = "LZ4_decompress_safe")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int Lz4Decompress(in byte src, ref byte dst, int length, int capacity);

    /// <summary>Applies an advice to a memory mapping.</summary>
    /// <param name="address">The page-aligned start address.</param>
    /// <param name="length">The number of bytes in the mapping.</param>
    /// <param name="advice">The operating-system advice value.</param>
    /// <returns>Zero on success; otherwise an error code.</returns>
    [UnsupportedOSPlatform("windows")]
    [LibraryImport(LibcLibraryName, EntryPoint = "madvise")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int Madvise(nint address, nuint length, int advice);

    /// <summary>Maps a memory region.</summary>
    /// <param name="address">The requested start address, or zero.</param>
    /// <param name="length">The number of bytes to map.</param>
    /// <param name="protection">The memory protection flags.</param>
    /// <param name="flags">The mapping flags.</param>
    /// <param name="fd">The file descriptor.</param>
    /// <param name="offset">The file offset.</param>
    /// <returns>The mapped address, or -1 on failure.</returns>
    [UnsupportedOSPlatform("windows")]
    [LibraryImport(LibcLibraryName, EntryPoint = "mmap")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial nint Mmap(nint address, nuint length, int protection, int flags, int fd, nint offset);

    /// <summary>Maps a memory region with a 64-bit file offset.</summary>
    /// <param name="address">The requested start address, or zero.</param>
    /// <param name="length">The number of bytes to map.</param>
    /// <param name="protection">The memory protection flags.</param>
    /// <param name="flags">The mapping flags.</param>
    /// <param name="fd">The file descriptor.</param>
    /// <param name="offset">The 64-bit file offset.</param>
    /// <returns>The mapped address, or -1 on failure.</returns>
    [SupportedOSPlatform("linux")]
    [LibraryImport(LibcLibraryName, EntryPoint = "mmap64")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial nint Mmap64(nint address, nuint length, int protection, int flags, SafeFileHandle fd, long offset);

    /// <summary>Replaces a file atomically on Windows.</summary>
    /// <param name="pending">The source path.</param>
    /// <param name="active">The destination path.</param>
    /// <param name="flags">The move flags.</param>
    /// <returns><see langword="true" /> on success.</returns>
    [SupportedOSPlatform("windows")]
    [LibraryImport(Kernel32LibraryName, EntryPoint = "MoveFileExW", SetLastError = true, StringMarshalling = StringMarshalling.Utf16)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
    [return: MarshalAs(UnmanagedType.Bool)]
    internal static partial bool MoveFileEx(string pending, string active, int flags);

    /// <summary>Unmaps a memory region.</summary>
    /// <param name="address">The start address of the mapping.</param>
    /// <param name="length">The number of bytes in the mapping.</param>
    /// <returns>Zero on success; otherwise an error code.</returns>
    [UnsupportedOSPlatform("windows")]
    [LibraryImport(LibcLibraryName, EntryPoint = "munmap")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int Munmap(nint address, nuint length);

    /// <summary>Opens a file descriptor through <c language="csharp">open(2)</c>.</summary>
    /// <param name="path">The NUL-terminated UTF-8 path bytes.</param>
    /// <param name="flags">
    /// The <c language="csharp">open(2)</c> flags. Creation flags such as <c language="csharp">O_CREAT</c> are not supported, because this declaration omits the
    /// variadic <c language="csharp">mode</c> argument.
    /// </param>
    /// <returns>The file descriptor, or a negative value on failure.</returns>
    /// <remarks>This import is valid on Unix platforms only.</remarks>
    [LibraryImport(LibcLibraryName, EntryPoint = "open", SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int OpenDirectoryDescriptor([In] byte[] path, int flags);

    /// <summary>Provides file access advice for a range.</summary>
    /// <param name="fd">The file descriptor.</param>
    /// <param name="offset">The start offset.</param>
    /// <param name="length">The number of bytes.</param>
    /// <param name="advice">The operating-system advice value.</param>
    /// <returns>Zero on success; otherwise an error code.</returns>
    [SupportedOSPlatform("linux")]
    [LibraryImport(LibcLibraryName, EntryPoint = "posix_fadvise")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int PosixFadvise(SafeFileHandle fd, long offset, long length, int advice);

    /// <summary>Renames a file atomically.</summary>
    /// <param name="pending">The NUL-terminated UTF-8 source path.</param>
    /// <param name="active">The NUL-terminated UTF-8 destination path.</param>
    /// <returns>Zero on success; otherwise an error code.</returns>
    [UnsupportedOSPlatform("windows")]
    [LibraryImport(LibcLibraryName, EntryPoint = "rename", SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int Rename([In] byte[] pending, [In] byte[] active);

    /// <summary>Initiates writeback for a file range.</summary>
    /// <param name="fd">The file descriptor.</param>
    /// <param name="offset">The start offset.</param>
    /// <param name="length">The number of bytes.</param>
    /// <param name="flags">The sync flags.</param>
    /// <returns>Zero on success; otherwise an error code.</returns>
    [SupportedOSPlatform("linux")]
    [LibraryImport(LibcLibraryName, EntryPoint = "sync_file_range", SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    internal static partial int SyncFileRange(SafeFileHandle fd, long offset, long length, uint flags);
}
