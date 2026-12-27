using System.IO;
using TUnit.Core.Exceptions;

namespace Squirix.Server.UnitTests.Acorin;

internal static class ScratchLeaseProbe
{
    internal static void RequireExclusiveLease(string path)
    {
        try
        {
            using var probe = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException)
        {
            return;
        }

        throw new SkipTestException("The scratch filesystem or runtime does not enforce exclusive lease access.");
    }
}
