#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Threading;

if (args.Length != 1)
{
    await Console.Error.WriteLineAsync("Expected the directory containing leader transfer reports.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

var lines = new List<string>
{
    "| RF | Mode | Starts | Pre-vote rounds | Transfer wins | Timer wins | Client p50 ms | Client p95 ms |",
    "| --- | --- | --- | --- | --- | --- | --- | --- |",
};
var machines = new HashSet<string>(StringComparer.Ordinal);
var milestones = new List<string>();
string[] modes = ["timer", "successor", "broadcast", "lost"];
int[] replicationFactors = [3, 5];
foreach (var replicas in replicationFactors)
{
    var suffix = replicas == 3 ? string.Empty : "-rf5";
    foreach (var mode in modes)
    {
        var path = Path.Join(args[0], $"mode-{mode}", $"failover-leader-stop-series{suffix}.json");
        using var document = JsonDocument.Parse(await File.ReadAllTextAsync(path, CancellationToken.None).ConfigureAwait(false));
        var report = document.RootElement;
        _ = machines.Add(report.GetProperty("machine").GetString()!);
        var samples = report.GetProperty("samples");
        var count = samples.GetArrayLength();
        if (!report.GetProperty("completed").GetBoolean() || count != 30)
            throw new InvalidDataException($"{mode} RF={replicas}: incomplete stop series");

        var rounds = 0;
        var transferred = 0;
        var firstProbes = new List<double>(count);
        var votes = new List<double>(count);
        var observed = new List<double>(count);
        foreach (var sample in samples.EnumerateArray())
        {
            var (sampleRounds, transfer, firstProbe, winnerVote) = SummarizeSample(sample, mode, replicas);
            rounds += sampleRounds;
            transferred += transfer ? 1 : 0;
            firstProbes.Add(firstProbe);
            votes.Add(winnerVote);
            var authority = sample.GetProperty("newLeaderMs");
            if (authority.ValueKind != JsonValueKind.Null)
                observed.Add(authority.GetDouble());
        }

        var expectsTransfer = string.Equals(mode, "successor", StringComparison.Ordinal) || string.Equals(mode, "broadcast", StringComparison.Ordinal);
        if (expectsTransfer != (transferred > 0))
            throw new InvalidDataException($"{mode} RF={replicas}: expected election path was never established");

        var p50 = report.GetProperty("fromStopStartP50Ms").GetDouble();
        var p95 = report.GetProperty("fromStopStartP95Ms").GetDouble();
        lines.Add(string.Create(CultureInfo.InvariantCulture, $"| {replicas} | {mode} | {count} | {rounds} | {transferred} | {count - transferred} | {p50:F0} | {p95:F0} |"));
        var authorityMedian = observed.Count == 0 ? "n/a" : Median(observed).ToString("F0", CultureInfo.InvariantCulture);
        milestones.Add(string.Create(CultureInfo.InvariantCulture, $"| {replicas} | {mode} | {Median(firstProbes):F0} | {Median(votes):F0} | {authorityMedian} | {observed.Count} |"));
    }
}

lines.AddRange([
    string.Empty,
    "Median milliseconds from stop start to each observed milestone. Authority is sampled by the cluster observer.",
    string.Empty,
    "| RF | Mode | First pre-vote | First vote by winner | Authority observed | Authority samples |",
    "| --- | --- | --- | --- | --- | --- |",
]);
lines.AddRange(milestones);
await Console.Out.WriteAsync((string.Join('\n', lines) + "\n").AsMemory(), CancellationToken.None).ConfigureAwait(false);
if (machines.Count != 1)
    throw new InvalidDataException("The series were recorded on different runners");

return 0;

static (int Rounds, bool Transfer, double FirstProbe, double WinnerVote) SummarizeSample(JsonElement sample, string mode, int replicas)
{
    var calls = sample.GetProperty("electionCalls");
    var stoppedLeader = sample.GetProperty("stoppedLeader").GetString()!;
    var newLeader = sample.GetProperty("newLeader").GetString()!;
    var newTerm = sample.GetProperty("newTerm").GetUInt64();
    var recipients = new HashSet<string>(StringComparer.Ordinal);
    var attempts = new HashSet<(string Target, ulong Term)>();
    var hints = 0;
    foreach (var call in calls.EnumerateArray())
    {
        if (!call.GetProperty("rpc").ValueEquals("hint"))
            continue;

        hints++;
        var sender = call.GetProperty("sender").GetString()!;
        var target = call.GetProperty("target").GetString()!;
        if (!string.Equals(sender, stoppedLeader, StringComparison.Ordinal) || string.Equals(target, sender, StringComparison.Ordinal))
            throw new InvalidDataException($"{mode} RF={replicas}: invalid source or target");

        _ = recipients.Add(target);
        _ = attempts.Add((target, call.GetProperty("term").GetUInt64() + 1));
    }

    var expected = mode switch
    {
        "timer" => 0,
        "broadcast" => replicas - 1,
        _ => 1,
    };
    if (hints != expected || recipients.Count != expected)
        throw new InvalidDataException($"{mode} RF={replicas}, stop {sample.GetProperty("iteration")}: unexpected hint recipients {string.Join(", ", recipients)}");

    var ballots = new Dictionary<(string Sender, string Target), int>();
    var rounds = new Dictionary<string, int>(StringComparer.Ordinal);
    var probes = new List<(double Time, bool Transfer)>();
    var vote = double.PositiveInfinity;
    var firstProbe = double.PositiveInfinity;
    foreach (var call in calls.EnumerateArray())
    {
        var rpc = call.GetProperty("rpc");
        var isVote = rpc.ValueEquals("vote");
        var transfer = rpc.ValueEquals("transfer-pre-vote");
        if (!isVote && !rpc.ValueEquals("pre-vote") && !transfer)
            continue;

        var sender = call.GetProperty("sender").GetString()!;
        var term = call.GetProperty("term").GetUInt64();
        var time = call.GetProperty("elapsedMs").GetDouble();
        var winner = string.Equals(sender, newLeader, StringComparison.Ordinal) && term == newTerm;
        if (isVote)
        {
            if (winner)
                vote = Math.Min(vote, time);

            continue;
        }

        if (transfer && !attempts.Contains((sender, term)))
            throw new InvalidDataException($"{mode} RF={replicas}: transfer pre-vote without matching hint");

        if (transfer && (string.Equals(mode, "lost", StringComparison.Ordinal) || string.Equals(mode, "timer", StringComparison.Ordinal)))
            throw new InvalidDataException($"{mode} RF={replicas}: unexpected transfer pre-vote");

        var ballot = (sender, call.GetProperty("target").GetString()!);
        var count = ballots.GetValueOrDefault(ballot) + 1;
        ballots[ballot] = count;
        rounds[sender] = Math.Max(rounds.GetValueOrDefault(sender), count);
        firstProbe = Math.Min(firstProbe, time);
        if (winner)
            probes.Add((time, transfer));
    }

    var hasWinningProbe = false;
    var transferred = false;
    var lastProbe = double.NegativeInfinity;
    for (var index = 0; index < probes.Count; index++)
    {
        var (time, transfer) = probes[index];
        if (time <= vote && time > lastProbe)
        {
            lastProbe = time;
            transferred = transfer;
            hasWinningProbe = true;
        }
    }

    if (!double.IsFinite(vote) || !hasWinningProbe)
        throw new InvalidDataException($"{mode} RF={replicas}: missing ballot for the winning term");

    var totalRounds = 0;
    foreach (var senderRounds in rounds.Values)
        totalRounds += senderRounds;

    return (totalRounds, transferred, firstProbe, vote);
}

static double Median(List<double> values)
{
    values.Sort();
    var middle = values.Count / 2;
    return (values.Count % 2) != 0 ? values[middle] : (values[middle - 1] + values[middle]) / 2;
}
