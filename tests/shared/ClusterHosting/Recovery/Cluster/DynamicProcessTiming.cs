using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;
using TUnit.Core;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Records sequential wall-clock phases outside the command latency samples.</summary>
internal sealed class DynamicProcessTiming : IDisposable
{
    private readonly string _label;
    private readonly List<(string Phase, double Duration)> _phases = [];
    private readonly long _start = Stopwatch.GetTimestamp();
    private string? _phase;
    private long _since;

    internal DynamicProcessTiming(string name, int replicas)
    {
        _label = string.Create(CultureInfo.InvariantCulture, $"{name} RF{replicas}");
        Begin("cluster startup");
    }

    public void Dispose()
    {
        Finish();
        TestContext.GetRequiredCurrent().Output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{_label} total {Stopwatch.GetElapsedTime(_start).TotalMilliseconds:F0} ms"));
    }

    internal void Begin(string phase)
    {
        Finish();
        _phase = phase;
        _since = Stopwatch.GetTimestamp();
        TestContext.GetRequiredCurrent().Output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{_label} +{Stopwatch.GetElapsedTime(_start, _since).TotalMilliseconds:F0} ms starting {phase}"));
    }

    internal JsonArray Snapshot()
    {
        Finish();
        var result = new JsonArray();
        foreach (var (phase, duration) in _phases)
        {
            JsonNode sample = new JsonObject { ["phase"] = phase, ["durationMs"] = duration };
            result.Add(sample);
        }

        return result;
    }

    private void Finish()
    {
        if (_phase == null)
            return;

        var duration = Stopwatch.GetElapsedTime(_since).TotalMilliseconds;
        _phases.Add((_phase, duration));
        TestContext.GetRequiredCurrent().Output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{_label} {_phase} elapsed {duration:F0} ms"));
        _phase = null;
    }
}
