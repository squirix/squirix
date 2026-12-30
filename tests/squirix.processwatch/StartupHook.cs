using System;
using System.Globalization;
using System.IO;
using System.Threading;

#pragma warning disable MA0047, RCS1110, S3903, MA0182 // The runtime resolves StartupHook by its exact global name.
/// <summary>Stops a test host when the process that started it disappears.</summary>
internal static class StartupHook
#pragma warning restore MA0047, RCS1110, S3903, MA0182
{
    internal static void Initialize()
    {
        if (Environment.GetEnvironmentVariable("SQUIRIX_TEST_RANGE_SAMPLING_SECONDS") is { } value)
        {
            var seconds = int.Parse(value, CultureInfo.InvariantCulture);
            if (seconds is < 1 or > 10)
                throw new InvalidOperationException("The test sampling interval must be between 1 and 10 seconds.");

            AppContext.SetData("Squirix.Test.RangeSamplingInterval", TimeSpan.FromSeconds(seconds));
        }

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
