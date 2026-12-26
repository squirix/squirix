using System;
using System.IO;
using System.Threading;

#pragma warning disable MA0047, RCS1110, S3903, MA0182 // The runtime resolves StartupHook by its exact global name.
/// <summary>Stops a test host when the process that started it disappears.</summary>
internal static class StartupHook
#pragma warning restore MA0047, RCS1110, S3903, MA0182
{
    internal static void Initialize()
    {
        var watcher = new Thread(WaitForRunnerExit) { IsBackground = true, Name = "E2E runner lifetime" };
        watcher.Start();
    }

    private static void WaitForRunnerExit()
    {
        try
        {
            while (Console.Read() != -1)
            {
                // Only EOF signals that the test runner has closed its end of the pipe.
            }
        }
        catch (IOException)
        {
            // A broken pipe also means that the runner can no longer own this server.
        }

        Environment.Exit(1);
    }
}
