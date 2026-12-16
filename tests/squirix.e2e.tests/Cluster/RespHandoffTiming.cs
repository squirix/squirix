using System;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;

namespace Squirix.E2ETests.Cluster;

/// <summary>Records sequential wall-clock phases outside the command latency samples.</summary>
internal sealed class RespHandoffTiming : IDisposable
{
    private readonly int _replicas;
    private readonly long _start = Stopwatch.GetTimestamp();
    private readonly JsonArray _phases = [];
    private long _since;
    private string? _phase;

    internal RespHandoffTiming(int replicas)
    {
        _replicas = replicas;
        Begin("cluster startup");
    }

    public void Dispose() => Finish();

    internal void Begin(string phase)
    {
        Finish();
        _phase = phase;
        _since = Stopwatch.GetTimestamp();
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"RESP RF{_replicas} +{Stopwatch.GetElapsedTime(_start, _since).TotalMilliseconds:F0} ms starting {phase}"));
    }

    internal JsonArray Snapshot()
    {
        Finish();
        return _phases.DeepClone().AsArray();
    }

    private void Finish()
    {
        if (_phase == null)
            return;

        var duration = Stopwatch.GetElapsedTime(_since).TotalMilliseconds;
        JsonNode sample = new JsonObject { ["phase"] = _phase, ["durationMs"] = duration };
        _phases.Add(sample);
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"RESP RF{_replicas} {_phase} elapsed {duration:F0} ms"));
        _phase = null;
    }
}
