#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include Evidence.cs

using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using static Squirix.Tools.Evidence;

var root = Option(args, "-Results");
var revision = Option(args, "-TestedRevision");
var marker = await LoadAsync(Option(args, "-RevisionFile")).ConfigureAwait(false);
Require(Revision(revision) && Same(marker.Text("tested"), revision), "Revision mismatch");
var cases = new JsonArray();
foreach (var rf in new[] { 3, 5 })
{
    var prefix = $"{rf}-replicas-handoff";
    var batches = await LoadAsync(Path.Join(root, prefix + ".batches.json")).ConfigureAwait(false);
    var timing = await LoadAsync(Path.Join(root, prefix + ".timing.json")).ConfigureAwait(false);
    var fault = await LoadAsync(Path.Join(root, prefix + ".fault.json")).ConfigureAwait(false);
    var restart = await LoadAsync(Path.Join(root, prefix + ".restart.json")).ConfigureAwait(false);
    var resp = await LoadAsync(Path.Join(root, $"{rf}-replicas-resp-handoff.json")).ConfigureAwait(false);
    Timeline(batches, fault, timing);
    Voters(fault, rf, "history-candidate");
    Require(
        fault.Number("sourceEpoch") == 1 && fault.Number("targetEpoch") == 3 && !Same(fault.Text("targetGroup"), fault.Text("sourceGroup")) &&
            !Same(fault.Text("promoted"), fault.Text("victim")) && fault.Number("promotedTerm") > fault.Number("victimTerm") &&
            timing.Metric("authorityObservedMs") > 0 && timing.Metric("firstSuccessfulReadMs") > 0,
        "Invalid native election");
    Require(
        restart.GetProperty("seedless").GetBoolean() && restart.Number("startedNodes") == rf + 1 &&
            Same(restart.Text("movingGroup"), fault.Text("targetGroup")) && restart.Number("movingEpoch") == fault.Number("targetEpoch") &&
            restart.Number("stoppingAt") <= restart.Number("stoppedAt") && restart.Number("stoppedAt") <= restart.Number("startingAt") &&
            restart.Number("startingAt") <= restart.Number("startedAt") && restart.Number("startedAt") <= restart.Number("verifiedAt"),
        "Invalid restart");
    var recovery = resp.GetProperty("recovery");
    Require(
        resp.Number("replicas") == rf && recovery.Number("replacementTerm") > recovery.Number("victimTerm") &&
            recovery.Metric("authorityObservedMs") > 0 && recovery.Metric("firstSuccessfulReadMs") > 0,
        "Invalid RESP election");
    var before = prefix + ".before-restart.history.json";
    var after = prefix + ".history.json";
    Require(new FileInfo(Path.Join(root, before)).Length > 0 && new FileInfo(Path.Join(root, after)).Length > 0, "Empty histories");
    string? clock = null;
    if (marker.TryGetProperty("runtime", out var runtime) && Same(runtime.GetString(), "linux") && Same(marker.Text("workload"), "dynamic-correctness-rf3-rf5"))
    {
        clock = $"rf{rf}-clock-expiry.json";
        CheckClock(await LoadAsync(Path.Join(root, clock)).ConfigureAwait(false), rf);
    }

    string? election = null;
    if (Array.IndexOf(args, "-RequireElection") >= 0)
    {
        election = $"{rf}-replicas-joined-follower.json";
        var item = await LoadAsync(Path.Join(root, election)).ConfigureAwait(false);
        var voters = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var voter in item.Rows("voters"))
            _ = voters.Add(voter.GetString()!);

        Require(
            voters.Count == rf && item.Number("joinedTerm") > item.Number("incumbentTerm") &&
                !Same(item.Text("electedJoiner"), item.Text("killedIncumbent")) && item.Rows("staleVotersRestarted").Length > 0 &&
                item.Number("joinerTermAtStop") >= item.Number("joinedTerm") && !Same(item.Text("successor"), item.Text("electedJoiner")) &&
                item.Number("successorTerm") > item.Number("joinerTermAtStop") && item.Number("recoveredReadAt") > item.Number("joinerStoppedAt") &&
                item.Number("successorWriteAt") >= item.Number("recoveredReadAt") && Same(item.Text("successorReadback"), "written-after-promoted-exit"),
            "Missing promoted follower evidence");
    }

    JsonNode entry = new JsonObject
    {
        ["replicas"] = rf,
        ["sourceGroup"] = batches.Text("sourceGroup"),
        ["targetGroup"] = batches.Text("targetGroup"),
        ["nativeTiming"] = prefix + ".timing.json",
        ["nativeFault"] = prefix + ".fault.json",
        ["nativeRestart"] = prefix + ".restart.json",
        ["batchPhases"] = prefix + ".batches.json",
        ["nativeHistories"] = new JsonArray(before, after),
        ["respTiming"] = $"{rf}-replicas-resp-handoff.json",
        ["promotedFollower"] = election,
        ["clockExpiry"] = clock,
    };
    cases.Add(entry);
}

var summary = new JsonObject
{
    ["tested"] = revision,
    ["targetFramework"] = "net10.0",
    ["runner"] = Environment.GetEnvironmentVariable("RUNNER_OS"),
    ["schedule"] = "fixed-regression",
    ["cases"] = cases,
};
await File.WriteAllTextAsync(Path.Join(root, "handoff-evidence.json"), summary.ToJsonString(), CancellationToken.None).ConfigureAwait(false);

static void Voters(JsonElement evidence, int count, string candidate)
{
    var voters = new HashSet<string>(StringComparer.Ordinal);
    foreach (var voter in evidence.Rows("voters"))
    {
        var name = voter.GetString();
        Require(!string.IsNullOrWhiteSpace(name) && voters.Add(name), "Missing or duplicate voter");
    }

    Require(voters.Count == count && voters.Contains(candidate), candidate);
}

static long Tick(JsonElement item, string field)
{
    return item.TryGetProperty(field, out var value) && value.ValueKind != JsonValueKind.Null ? value.GetInt64() : 0;
}

static void Timeline(JsonElement batches, JsonElement fault, JsonElement timing)
{
    var frequency = batches.Number("ticksPerSecond");
    var join = timing.Number("joinAt");
    var cut = timing.Number("cutoverAt");
    var failed = timing.Number("faultAt");
    var exited = timing.Number("exitedAt");
    var recovered = timing.Number("authorityObservedAt");
    var source = fault.Text("sourceGroup");
    var target = fault.Text("targetGroup");
    Require(
        frequency > 0 && frequency == timing.Number("frequency") && Same(source, batches.Text("sourceGroup")) && Same(target, batches.Text("targetGroup")) &&
            cut == fault.Number("cutoverAt") && failed == fault.Number("faultAt") && exited == fault.Number("exitedAt") && recovered == fault.Number("recoveredAt") &&
            join < cut && cut < failed && failed <= exited && exited < recovered &&
            timing.Metric("firstSuccessfulReadMs") + 0.000101 >= (exited - failed) * 1000.0 / frequency,
        "Inconsistent election timeline");
    var ids = new HashSet<string>(StringComparer.Ordinal);
    var attempts = batches.Rows("attempts");
    var samples = new List<double>(attempts.Length);
    var populated = false;
    var slowest = string.Empty;
    double longest = 0;
    foreach (var batch in attempts)
    {
        var id = batch.Text("attempt");
        var from = batch.Text("sourceGroup");
        var to = batch.Text("targetGroup");
        Require(Identity(id) && ids.Add(id) && Identity(from) && Identity(to) && !Same(from, to), "Invalid attempt");
        var phase = batch.GetProperty("boundaries");
        var begun = Tick(phase, "begun");
        var frozen = Tick(batch, "frozenAt");
        var seal = Tick(batch, "sealedAt");
        var ready = Tick(phase, "target-ready");
        var decision = Tick(phase, "decision");
        var applied = Tick(phase, "target-applied");
        var activated = Tick(batch, "activatedAt");
        var complete = batch.GetProperty("abortedAt").ValueKind == JsonValueKind.Null && begun > 0 && frozen >= begun &&
            seal >= frozen && ready >= seal && decision >= ready && applied >= decision && activated >= applied && activated > frozen;
        Require(complete == (batch.GetProperty("stallMs").ValueKind != JsonValueKind.Null), id);
        if (!complete)
            continue;

        var stall = batch.Metric("stallMs");
        Require(stall > 0 && Math.Abs(stall - ((activated - frozen) * 1000.0 / frequency)) <= 0.000101, id);
        if (!Same(from, source) || !Same(to, target))
            continue;

        Require(begun >= join && activated <= failed, id);
        samples.Add(stall);
        if (stall > longest)
        {
            longest = stall;
            slowest = id;
        }

        populated |= batch.Number("keys") > 0 && batch.Number("bytes") > 0;
    }

    samples.Sort();
    var worst = batches.GetProperty("slowestBatch");
    Require(
        populated && samples.Count == batches.Number("completedSamples") && batches.Metric("p99StallMs").CompareTo(samples[Convert.ToInt32(Math.Ceiling(samples.Count * 0.99)) - 1]) == 0 &&
            batches.Metric("slowestStallMs").CompareTo(longest) == 0 && Same(worst.Text("attempt"), slowest) && Same(worst.Text("sourceGroup"), source) &&
            Same(worst.Text("targetGroup"), target) && worst.Metric("stallMs").CompareTo(longest) == 0,
        "Invalid stall statistics");
}

static void CheckClock(JsonElement clock, int rf)
{
    Voters(clock, rf, "clock-candidate");
    Require(
        clock.Number("replicas") == rf && Identity(clock.Text("group")) && clock.Number("epoch") == 3 &&
            !string.IsNullOrWhiteSpace(clock.Text("victim")) && !string.IsNullOrWhiteSpace(clock.Text("replacement")) &&
            !string.Equals(clock.Text("victim"), clock.Text("replacement"), StringComparison.OrdinalIgnoreCase) && clock.Number("victimTerm") >= 2 &&
            clock.Number("replacementTerm") > clock.Number("victimTerm"),
        "Clock election");
    Require(
        Same(clock.Text("refusalStatus"), "Unavailable") && Same(clock.Text("refusalDetail"), "replica_expiration_pending") &&
            Same(clock.Text("recoveredValue"), "before-expiry") && clock.GetProperty("removed").GetBoolean() &&
            Same(clock.Text("recreatedValue"), "fresh-after-delete"),
        "Changed value at expiry");
    var refused = clock.GetProperty("refusedUnskewedUtc").GetDateTimeOffset();
    var recovered = clock.GetProperty("recoveredUnskewedUtc").GetDateTimeOffset();
    var deleted = clock.GetProperty("missAfterDeleteUtc").GetDateTimeOffset();
    var recreated = clock.GetProperty("recreatedUnskewedUtc").GetDateTimeOffset();
    var deadline = clock.GetProperty("originalDeadlineUtc").GetDateTimeOffset();
    var baseline = clock.GetProperty("probeBaselineDeadlineUtc").GetDateTimeOffset();
    var behind = clock.GetProperty("probeBehindDeadlineUtc").GetDateTimeOffset();
    var stepped = clock.GetProperty("probeSteppedDeadlineUtc").GetDateTimeOffset();
    var restored = clock.GetProperty("probeRestoredDeadlineUtc").GetDateTimeOffset();
    var pid = clock.GetProperty("clockBaseline").Number("pid");
    var previous = DateTimeOffset.MinValue;
    foreach (var (name, seconds) in new[] { ("clockBaseline", 0), ("clockSlow", -240), ("clockFast", 240) })
    {
        var sample = clock.GetProperty(name);
        var started = sample.GetProperty("startedUtc").GetDateTimeOffset();
        var reference = sample.GetProperty("sampledUtc").GetDateTimeOffset().AddSeconds(-seconds);
        var finished = sample.GetProperty("finishedUtc").GetDateTimeOffset();
        Require(
            pid > 0 && sample.Number("pid") == pid && previous <= started && started <= reference && reference <= finished &&
                (finished - started).TotalSeconds < 1 && finished <= refused,
            "Invalid process clock sample " + name);
        previous = finished;
    }

    Require(
        stepped > refused && Math.Abs((baseline - behind).TotalSeconds) < 1 && Math.Abs((baseline - stepped).TotalSeconds) < 1 &&
            Math.Abs((restored - baseline).TotalSeconds) < 1,
        "Changed control deadline");
    Require(
        clock.Number("referenceMarginSeconds") == 1 && clock.Number("stepSeconds") == 240 && refused <= recovered &&
            recovered <= deleted && deleted <= recreated && recreated.AddSeconds(1) < deadline && refused.AddSeconds(239) > deadline &&
            Math.Abs((clock.GetProperty("recoveredDeadlineUtc").GetDateTimeOffset() - deadline).TotalSeconds) < 1,
        "Changed deadline");
}
