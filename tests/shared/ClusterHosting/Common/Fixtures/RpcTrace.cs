#if SQUIRIX_RPC_TRACE
using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;

namespace Squirix.Testing.ClusterHosting.Fixtures;

/// <summary>Samples queue latency on an independent thread so a saturated pool cannot hide its own delay.</summary>
internal static class RpcTrace
{
    private static readonly ConcurrentQueue<(long At, string Stage, int Port, int Id, long Value, int ThreadId)> Events = new();
    private static int _started;
    private static int _pending;

    internal static void Start()
    {
        var directory = Environment.GetEnvironmentVariable("SQUIRIX_TRACE_DIR");
        if (string.IsNullOrEmpty(directory) || Interlocked.Exchange(ref _started, 1) != 0)
            return;

        AppContext.SetData("Squirix.RpcTrace", (Action<string, int, int, long>)Record);
        var worker = new Thread(() => Sample(directory)) { IsBackground = true, Name = "RPC diagnostics" };
        worker.Start();
    }

    internal static void Record(string stage, int port, int id, long value) =>
        Events.Enqueue((Stopwatch.GetTimestamp(), stage, port, id, value, Environment.CurrentManagedThreadId));

    private static void Sample(string directory)
    {
        using var process = Process.GetCurrentProcess();
        using var output = new TextWriterTraceListener(Path.Join(directory, string.Create(CultureInfo.InvariantCulture, $"rpc-{Environment.ProcessId}.csv")));
        output.WriteLine("tick,stage,port,id,value,thread");
        output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{Stopwatch.GetTimestamp()},clock,{Environment.ProcessorCount},0,{Stopwatch.Frequency},0"));
        using var interval = new ManualResetEvent(false);
        while (!Environment.HasShutdownStarted)
        {
            var now = Stopwatch.GetTimestamp();
            if (Interlocked.Exchange(ref _pending, 1) == 0)
            {
                _ = ThreadPool.QueueUserWorkItem(
                    static queued =>
                    {
                        Record("delay-us", 0, 0, Stopwatch.GetElapsedTime(queued).Ticks / TimeSpan.TicksPerMicrosecond);
                        Volatile.Write(ref _pending, 0);
                    },
                    now,
                    false);
            }

            Record("pool", ThreadPool.ThreadCount, Environment.ProcessorCount, ThreadPool.PendingWorkItemCount);
            Record("cpu-ms", GC.CollectionCount(0), GC.CollectionCount(2), process.TotalProcessorTime.Ticks / TimeSpan.TicksPerMillisecond);
            Record("gc-us", 0, 0, GC.GetTotalPauseDuration().Ticks / TimeSpan.TicksPerMicrosecond);
            while (Events.TryDequeue(out var entry))
                output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{entry.At},{entry.Stage},{entry.Port},{entry.Id},{entry.Value},{entry.ThreadId}"));

            output.Flush();
            _ = interval.WaitOne(100);
        }
    }
}
#endif
