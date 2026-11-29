using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Runs bounded commands for disposable Docker environments.</summary>
internal static class ToolCommand
{
    private const string CapturedOutput = "ToolCommand.CapturedOutput";

    /// <summary>Reads retained child output from a command failure.</summary>
    /// <param name="failure">The error reported by the command runner.</param>
    /// <returns>The captured output when the command returned a failing exit code.</returns>
    internal static string? GetFailureOutput(Exception failure) => failure.Data[CapturedOutput] as string;

    /// <summary>Runs an executable and collects its standard output and error.</summary>
    /// <param name="arguments">The executable followed by its argument list.</param>
    /// <param name="directory">The working directory.</param>
    /// <param name="timeout">The execution limit.</param>
    /// <param name="check">Whether a nonzero exit is a failure.</param>
    /// <param name="cancellationToken">Cancels the command and stops its process tree.</param>
    /// <returns>Both output streams.</returns>
    internal static async Task<(string Output, string Error)> RunAsync(
        string[] arguments, string directory, TimeSpan timeout, bool check, CancellationToken cancellationToken)
    {
        var start = StartInfo(arguments, directory);
        using var process = Process.Start(start) ?? NotStarted(arguments[0]);
        using var readStop = new CancellationTokenSource();
        var output = process.StandardOutput.ReadToEndAsync(readStop.Token);
        var errors = process.StandardError.ReadToEndAsync(readStop.Token);
        await Task.WhenAll(
            output,
            errors,
            WaitAndLimitDrainingAsync(process, readStop, timeout, cancellationToken)).ConfigureAwait(false);
        var stdout = await output.ConfigureAwait(false);
        var stderr = await errors.ConfigureAwait(false);
        return !check || process.ExitCode == 0 ? (stdout, stderr) : Failed(arguments[0], process.ExitCode, stdout + stderr);
    }

    /// <summary>Creates an argument-list based process descriptor for a command.</summary>
    /// <param name="arguments">The executable followed by its argument list.</param>
    /// <param name="directory">The working directory.</param>
    /// <returns>The descriptor with both output streams redirected.</returns>
    internal static ProcessStartInfo StartInfo(string[] arguments, string directory)
    {
        var start = new ProcessStartInfo(arguments[0])
        {
            WorkingDirectory = directory,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (var argument in arguments.AsSpan(1))
            start.ArgumentList.Add(argument);

        return start;
    }

    /// <summary>Waits for an already-started process, stopping it when the timeout or cancellation fires.</summary>
    /// <param name="process">The process owned by the caller.</param>
    /// <param name="timeout">The execution limit.</param>
    /// <param name="cancellationToken">Cancels the command and stops its process tree.</param>
    /// <returns>A task that completes when the process stops.</returns>
    /// <exception cref="TimeoutException">The process did not exit before the execution limit.</exception>
    internal static async Task WaitAsync(Process process, TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        stop.CancelAfter(timeout);
        try
        {
            await process.WaitForExitAsync(stop.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException error)
        {
            await StopAsync(process).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            throw Timeout(process.StartInfo.FileName, timeout, error);
        }
    }

    /// <summary>Stops a process tree and waits for the owned process to exit.</summary>
    /// <param name="process">The process owned by the caller.</param>
    /// <returns>A task that completes when the process stops.</returns>
    internal static async Task StopAsync(Process process)
    {
        if (process.HasExited)
            return;

        try
        {
            process.Kill(true);
        }
        catch (InvalidOperationException) when (process.HasExited)
        {
            // The process exited after HasExited was checked.
        }

        await process.WaitForExitAsync(CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, CancellationToken.None).ConfigureAwait(false);
    }

    private static async Task WaitAndLimitDrainingAsync(Process process, CancellationTokenSource readStop, TimeSpan timeout, CancellationToken cancellationToken)
    {
        try
        {
            await WaitAsync(process, timeout, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            readStop.CancelAfter(TimeSpan.FromSeconds(30));
        }
    }

    private static Process NotStarted(string executable) => throw new IOException($"Could not start {executable}.");

    private static (string Output, string Error) Failed(string executable, int code, string output)
    {
        var failure = new IOException(string.Create(CultureInfo.InvariantCulture, $"{executable} failed with exit code {code}: {output}"));
        failure.Data[CapturedOutput] = output;
        throw failure;
    }

    private static TimeoutException Timeout(string executable, TimeSpan timeout, Exception inner) =>
        new(string.Create(CultureInfo.InvariantCulture, $"Command exceeded its {timeout.TotalSeconds}s limit: {executable}"), inner);
}
