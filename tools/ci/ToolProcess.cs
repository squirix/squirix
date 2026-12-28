using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

internal static class ToolProcess
{
    internal static async Task<string> RunAsync(string file, string[] arguments, bool capture = false)
    {
        var start = new ProcessStartInfo(file) { UseShellExecute = false, RedirectStandardOutput = capture };
        foreach (var argument in arguments)
            start.ArgumentList.Add(argument);

        using var child = Process.Start(start) ?? Failed(file, -1);
        var output = capture ? await child.StandardOutput.ReadToEndAsync(CancellationToken.None).ConfigureAwait(false) : string.Empty;
        await child.WaitForExitAsync(CancellationToken.None).ConfigureAwait(false);
        return child.ExitCode == 0 ? output : throw new InvalidOperationException($"{file} exited with code {child.ExitCode}.");
    }

    private static Process Failed(string file, int code) => throw new IOException($"Could not start {file} ({code}).");
}
