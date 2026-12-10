using System;
using System.IO;

namespace Squirix.Server.LocalCache.Acorin;

#pragma warning disable CA1032, RCS1194 // This internal signal is only valid when a write fails before publication.
/// <summary>Signals scratch capacity exhaustion before a backing update becomes visible.</summary>
internal sealed class ScratchCapacityException : IOException
{
    internal const int WindowsDiskFull = -2147024784;
    internal const int UnixNoSpace = 28;

    private const int WindowsHandleDiskFull = -2147024857;
    private const int UnixNoSpaceHResult = -2147024868;

    internal ScratchCapacityException()
        : this(new IOException("The scratch backing budget is exhausted."))
    {
        QuotaExhausted = true;
    }

    internal ScratchCapacityException(IOException error, bool segmentUnavailable = false)
        : base("Acorin ran out of scratch space.", error)
    {
        SegmentUnavailable = segmentUnavailable;
    }

    internal bool SegmentUnavailable { get; }

    internal bool QuotaExhausted { get; }

    internal static bool IsUnavailable(Exception error)
    {
        const int windowsWriteProtected = -2147024877;
        const int unixReadOnlyFileSystem = 30;
        return error is UnauthorizedAccessException or DirectoryNotFoundException ||
            (error is IOException io && (IsSpaceExhausted(io) ||
                io.HResult == (OperatingSystem.IsWindows() ? windowsWriteProtected : unixReadOnlyFileSystem)));
    }

    internal static bool IsSpaceExhausted(IOException error) => OperatingSystem.IsWindows()
        ? error.HResult is WindowsDiskFull or WindowsHandleDiskFull
        : (error.HResult is UnixNoSpace or UnixNoSpaceHResult) ||
          (OperatingSystem.IsLinux() && error.HResult == 122) ||
          (OperatingSystem.IsMacOS() && error.HResult == 69);
}
#pragma warning restore CA1032, RCS1194
