using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.RegisterTestKit;

/// <summary>One serial, line-framed Knossos session per test host. The JVM exits on stdin EOF.</summary>
internal static class Knossos
{
    private static readonly SemaphoreSlim Gate = new(1, 1);
    private static Process? _worker;
    private static int _index;

    internal static async Task<bool> CheckAsync(string history, CancellationToken token)
    {
        await Gate.WaitAsync(token).ConfigureAwait(false);
        try
        {
            if (_worker == null)
            {
                _worker = Start();
                _index = 0;
            }

            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            deadline.CancelAfter(TimeSpan.FromSeconds(120));
            try
            {
                // Closing the peer also unblocks anonymous pipes that cannot cancel pending I/O.
                await using var stop = deadline.Token.Register(Stop, _worker);
                await _worker.StandardInput.WriteLineAsync(history.AsMemory(), deadline.Token).ConfigureAwait(false);
                var response = await _worker.StandardOutput.ReadLineAsync(deadline.Token).ConfigureAwait(false);
                deadline.Token.ThrowIfCancellationRequested();
                return ParseVerdict(response, _index++);
            }
            catch (Exception error) when (deadline.IsCancellationRequested && !token.IsCancellationRequested)
            {
                throw new TimeoutException("Knossos did not return a verdict within 120 seconds.", error);
            }
        }
        catch
        {
            if (_worker != null)
            {
                Stop(_worker);
                _worker.Dispose();
                _worker = null;
            }

            token.ThrowIfCancellationRequested();
            throw;
        }
        finally
        {
            _ = Gate.Release();
        }
    }

    internal static bool ParseVerdict(string? response, int index)
    {
        var prefix = "KNOSSOS " + index.ToString(CultureInfo.InvariantCulture);
        var accepted = string.Equals(response, prefix + " PASS", StringComparison.Ordinal);
        return accepted || string.Equals(response, prefix + " REJECT", StringComparison.Ordinal)
            ? accepted
            : throw new InvalidDataException($"Missing or unexpected Knossos verdict for {prefix}: {response}");
    }

    private static Process Start()
    {
        var root = new DirectoryInfo(AppContext.BaseDirectory);
        while (root != null && !File.Exists(Path.Join(root.FullName, "tools/ci/knossos/check.clj")))
            root = root.Parent;
        if (root == null)
            throw new FileNotFoundException("Cannot find tools/ci/knossos/check.clj above the test host.");

        var jars = Path.Join(root.FullName, "artifacts", "knossos");
        if (!Directory.Exists(jars) || !HasVersion(jars, "knossos", "0.3.17") || !HasVersion(jars, "clojure", "1.12.4"))
            throw new FileNotFoundException("Missing Knossos dependencies. See tools/ci/knossos/README.md.");
        var start = new ProcessStartInfo("java")
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            UseShellExecute = false,
            CreateNoWindow = true,
            ArgumentList =
            {
                "-XX:TieredStopAtLevel=1", "-Dfile.encoding=UTF-8", "-cp", Path.Join(jars, "*"), "clojure.main",
                Path.Join(root.FullName, "tools/ci/knossos/check.clj"), "--stream",
            },
        };
        return Process.Start(start)!;
    }

    private static bool HasVersion(string directory, string name, string version)
    {
        var matches = Directory.GetFiles(directory, name + "-*.jar");
        return matches.Length == 1 && string.Equals(Path.GetFileName(matches[0]), $"{name}-{version}.jar", StringComparison.Ordinal);
    }

    private static void Stop(object? state)
    {
        try
        {
            if (state is Process { HasExited: false } process)
                process.Kill();
        }
        catch (InvalidOperationException) when (state is Process { HasExited: true })
        {
            // The JVM exited between the status check and termination.
        }
    }
}
