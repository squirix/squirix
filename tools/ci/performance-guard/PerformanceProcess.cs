using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Runs the guard's child processes with bounded execution time and retained output.</summary>
internal static class PerformanceProcess
{
    /// <summary>Executes a command with the guard's environment and writes stdout and stderr into a log.</summary>
    /// <param name="arguments">Executable and its arguments.</param>
    /// <param name="directory">Working directory of the command.</param>
    /// <param name="log">The destination log file.</param>
    /// <param name="timeoutSeconds">The execution timeout.</param>
    /// <param name="cancellationToken">Cancels execution.</param>
    /// <returns>A task that completes when the command and output streams have stopped.</returns>
    internal static async Task ExecuteAsync(IReadOnlyList<string> arguments, string directory, string log, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await Console.Out.WriteLineAsync($"Running {arguments[0]} in {directory}; log: {log}".AsMemory(), cancellationToken).ConfigureAwait(false);
        _ = Directory.CreateDirectory(Path.GetDirectoryName(log)!);
        var stream = new StreamWriter(log);
        await using var streamScope = stream.ConfigureAwait(false);
        var sink = TextWriter.Synchronized(stream);

        using var process = Start(arguments, directory);
        using var readerStop = new CancellationTokenSource();
        await Task.WhenAll(
            CopyLinesAsync(process.StandardOutput, sink, readerStop.Token),
            CopyLinesAsync(process.StandardError, sink, readerStop.Token),
            WaitAndLimitDrainingAsync(process, readerStop, timeoutSeconds, cancellationToken)).ConfigureAwait(false);
        RequireSuccess(process, arguments[0]);
    }

    /// <summary>Resolves a local revision to its full commit SHA.</summary>
    /// <param name="directory">The repository root.</param>
    /// <param name="cancellationToken">Cancels execution.</param>
    /// <param name="revision">The branch or commit to resolve.</param>
    /// <returns>The full commit SHA.</returns>
    internal static async Task<string> GitCommitAsync(string directory, CancellationToken cancellationToken, string revision = "HEAD")
    {
        using var process = Start(["git", "rev-parse", "--verify", $"{revision}^{{commit}}"], directory);
        var output = process.StandardOutput.ReadToEndAsync(CancellationToken.None);
        var error = process.StandardError.ReadToEndAsync(CancellationToken.None);
        await WaitAsync(process, 60, cancellationToken).ConfigureAwait(false);
        var sha = (await output.ConfigureAwait(false)).Trim();
        var diagnostic = await error.ConfigureAwait(false);
        RequireSuccess(process, "git", diagnostic);
        return sha;
    }

    private static Process Start(IReadOnlyList<string> arguments, string directory)
    {
        var start = new ProcessStartInfo(arguments[0])
        {
            WorkingDirectory = directory,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        for (var index = 1; index < arguments.Count; index++)
            start.ArgumentList.Add(arguments[index]);

        _ = start.Environment.Remove("SQUIRIX_BENCHMARK_SMOKE");
        _ = start.Environment.Remove("SQUIRIX_E2E_BENCHMARK_IN_PROCESS");
        _ = start.Environment.Remove("SQUIRIX_BENCH_QUICK");
        _ = start.Environment.Remove("BDN_ARTIFACTS");
        start.Environment["RunAnalyzers"] = "false";
        start.Environment["EnforceCodeStyleInBuild"] = "false";
        return Process.Start(start) ?? NotStarted(arguments[0]);
    }

    private static Process NotStarted(string executable) => throw new IOException($"Could not start {executable}.");

    private static async Task WaitAndLimitDrainingAsync(Process process, CancellationTokenSource readerStop, int seconds, CancellationToken cancellationToken)
    {
        try
        {
            await WaitAsync(process, seconds, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            readerStop.CancelAfter(TimeSpan.FromSeconds(30));
        }
    }

    private static async Task WaitAsync(Process process, int seconds, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(seconds));
        try
        {
            await process.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException error)
        {
            try
            {
                if (!process.HasExited)
                    process.Kill(true);
            }
            catch (Exception killError) when ((killError is InvalidOperationException or Win32Exception) && process.HasExited)
            {
                // Exit can race with killing the process.
            }

            await process.WaitForExitAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, CancellationToken.None).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            throw new TimeoutException(string.Create(CultureInfo.InvariantCulture, $"Command exceeded its {seconds}s timeout."), error);
        }
    }

    private static async Task CopyLinesAsync(StreamReader source, TextWriter sink, CancellationToken cancellationToken)
    {
        while (await source.ReadLineAsync(cancellationToken).ConfigureAwait(false) is { } line)
            await sink.WriteLineAsync(line.AsMemory(), cancellationToken).ConfigureAwait(false);
    }

    private static void RequireSuccess(Process process, string executable, string? diagnostic = null)
    {
        if (process.ExitCode != 0)
            throw new IOException(string.Create(CultureInfo.InvariantCulture, $"{executable} exited with code {process.ExitCode}. {diagnostic?.Trim()}"));
    }
}
