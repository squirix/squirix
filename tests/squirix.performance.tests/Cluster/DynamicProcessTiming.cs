using System;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;
using TUnit.Core;

namespace Squirix.PerformanceTests.Cluster;

/// <summary>Records sequential wall-clock phases outside the command latency samples.</summary>
internal sealed class DynamicProcessTiming : IDisposable
{
    private readonly string _label;
    private readonly JsonArray _phases = [];
    private readonly long _start = Stopwatch.GetTimestamp();
    private string? _phase;
    private long _since;

    internal DynamicProcessTiming(DynamicProcessScenario.Scenario scenario, int replicas)
    {
        var name = scenario == DynamicProcessScenario.Scenario.RespHandoff ? "RESP" : Enum.GetName(scenario) ?? "Unknown";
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
        return _phases.DeepClone().AsArray();
    }

    private void Finish()
    {
        if (_phase == null)
            return;

        var duration = Stopwatch.GetElapsedTime(_since).TotalMilliseconds;
        JsonNode sample = new JsonObject { ["phase"] = _phase, ["durationMs"] = duration };
        _phases.Add(sample);
        TestContext.GetRequiredCurrent().Output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{_label} {_phase} elapsed {duration:F0} ms"));
        _phase = null;
    }
}
