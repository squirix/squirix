using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;

namespace Squirix.Server.Node.Observability.Metrics;

/// <summary>Collects process counters only when the node metrics endpoint is scraped.</summary>
internal static class NodeProcessMetrics
{
    internal static void Append(StringBuilder output)
    {
        try
        {
            using var process = Process.GetCurrentProcess();
            var cpu = process.TotalProcessorTime.TotalSeconds;
            _ = output.Append(CultureInfo.InvariantCulture, $"process_cpu_seconds_total {cpu}\n");
            _ = output.Append(CultureInfo.InvariantCulture, $"process_resident_memory_bytes {process.WorkingSet64}\n");
        }
        catch (Exception error) when (error is InvalidOperationException or Win32Exception or NotSupportedException)
        {
            // Unavailable process counters are not zero readings.
        }

        if (!OperatingSystem.IsLinux())
            return;

        try
        {
            foreach (var line in File.ReadLines("/proc/self/io"))
            {
                if (!line.StartsWith("write_bytes:", StringComparison.Ordinal))
                    continue;

                if (long.TryParse(line.AsSpan("write_bytes:".Length).Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var bytes))
                    _ = output.Append(CultureInfo.InvariantCulture, $"process_disk_write_bytes_total {bytes}\n");

                break;
            }
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            // A restricted procfs mount must not hide unrelated metrics.
        }
    }
}
