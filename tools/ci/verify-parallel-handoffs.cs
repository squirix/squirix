#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

foreach (var rf in new[] { 3, 5 })
{
    foreach (var direction in new[] { "forward", "reverse" })
        foreach (var first in new[] { "source", "target" })
        {
            var second = string.Equals(first, "source", StringComparison.Ordinal) ? "target" : "source";
            var slots = await ReadAsync(
                $"parallel-slots-rf{rf}-{direction}-{first}.jsonl",
                [
                    "both-frozen", "decision", "published", "second-complete-first-held",
                    "election", "catalog-successor-first-still-held", "rejected-duplicate-activation-and-overlap",
                    "election", $"{first}-successor-held", "election", $"{second}-successor-held",
                    "decision", "published", "election", "target-successor", "cold-restart", "verified-cold-restart",
                ]).ConfigureAwait(false);
            CheckSlots(slots, string.Equals(direction, "forward", StringComparison.Ordinal) ? 0 : 1, string.Equals(first, "source", StringComparison.Ordinal));
        }

    string[] extra = rf == 5 ? ["decision", "published"] : [];
    var groups = await ReadAsync(
        $"parallel-groups-rf{rf}.jsonl",
        [
            "reverse-refused", "election", "reverse-refused-after-election",
            "decision", "published", "reverse-frozen", "election", "reverse-successor", "decision", "published",
            .. extra, "cold-restart", "verified-cold-restart",
        ]).ConfigureAwait(false);
    CheckGroups(groups, rf);
    var proofs = await ReadAsync(
        $"parallel-proofs-rf{rf}.jsonl",
        [
            "both-frozen", "both-sealed", "election", "decision",
            "mixed-proofs-refused", "published", "decision", "stale-proofs-refused", "published", "cold-restart", "verified-cold-restart",
        ]).ConfigureAwait(false);
    CheckProofs(proofs);
}

CheckWorker(await ReadAsync(
    "parallel-worker-rf5.jsonl",
    [
        "both-frozen", "decision", "worker-both-decided", "worker-published",
        "election", "worker-resumed", "worker-published", "cold-restart", "verified-cold-restart",
    ]).ConfigureAwait(false));

async Task<JsonElement[]> ReadAsync(string file, string[] phases)
{
    Console.WriteLine($"Checking {file}");
    var lines = await File.ReadAllLinesAsync(Path.Join(args[0], file), CancellationToken.None).ConfigureAwait(false);
    if (lines.Length != phases.Length)
        throw new InvalidDataException($"Expected {phases.Length} events, got {lines.Length}.");

    var events = new JsonElement[lines.Length];
    for (var i = 0; i < lines.Length; i++)
    {
        var item = JsonElement.Parse(lines[i]);
        if (!string.Equals(Text(item, "phase"), phases[i], StringComparison.Ordinal))
            throw new InvalidDataException($"Expected {phases[i]} at line {i + 1}.");

        if (string.Equals(phases[i], "election", StringComparison.Ordinal) && Number(item, "newTerm") <= Number(item, "oldTerm"))
            throw new InvalidDataException($"Election at line {i + 1} did not advance the term.");

        events[i] = item;
    }

    return events;
}

static void CheckSlots(JsonElement[] trace, int held, bool sourceFirst)
{
    var before = trace[5];
    var rejected = trace[6];
    var slots = before.GetProperty("slots");
    if (!string.Equals(Text(trace[4], "group"), "cluster-catalog", StringComparison.Ordinal) || Number(before, "catalogTerm") != Number(trace[4], "newTerm") ||
        Number(rejected, "catalogTerm") != Number(before, "catalogTerm") ||
        Number(rejected, "revision") < checked(Number(before, "revision") + 3) ||
        slots.GetArrayLength() != 3 || Number(slots[held], "attempt") == 0 || Number(slots[1 - held], "claim") != 0 ||
        !JsonElement.DeepEquals(slots, rejected.GetProperty("slots")))
        throw new InvalidDataException("Rejected transfers changed the catalog or failed to advance its revision.");

    var claim = slots[held];
    var source = Text(trace[sourceFirst ? 7 : 9], "group");
    var target = Text(trace[13], "group");
    if (!string.Equals(source, Group(claim, "owner"), StringComparison.Ordinal) || !string.Equals(target, Group(claim, "target"), StringComparison.Ordinal) ||
        string.Equals(source, target, StringComparison.Ordinal) || !string.Equals(Text(trace[sourceFirst ? 9 : 7], "group"), target, StringComparison.Ordinal))
        throw new InvalidDataException("Election outside the held transfer.");

    foreach (var index in new[] { 7, 9 })
    {
        var election = trace[index];
        var after = Slot(trace[index + 1], held);
        if (string.Equals(Text(election, "victim"), Text(election, "successor"), StringComparison.Ordinal) ||
            !string.Equals(Text(after, "attemptId"), Text(claim, "attemptId"), StringComparison.Ordinal) || Number(after, "attempt") != Number(claim, "attempt"))
            throw new InvalidDataException("Leader replacement did not preserve the held attempt.");
    }
}

static void CheckGroups(JsonElement[] trace, int rf)
{
    var initial = trace[0].GetProperty("slots");
    var reverse = Slot(trace[5], 1);
    var final = trace[^1].GetProperty("slots");
    if (Number(initial[1], "claim") != 0 || Number(Slot(trace[2], 1), "claim") != 0 || Number(reverse, "claim") == 0 ||
        !string.Equals(Group(initial[0], "target"), Group(reverse, "owner"), StringComparison.Ordinal) || !string.Equals(Group(initial[0], "owner"), Group(reverse, "target"), StringComparison.Ordinal) ||
        !string.Equals(Group(final[0], "owner"), Group(reverse, "owner"), StringComparison.Ordinal) || !string.Equals(Group(final[1], "owner"), Group(reverse, "target"), StringComparison.Ordinal))
        throw new InvalidDataException("Invalid opposing claims.");

    if (!string.Equals(Text(trace[1], "group"), "cluster-catalog", StringComparison.Ordinal) || !string.Equals(Text(trace[6], "group"), Group(reverse, "owner"), StringComparison.Ordinal))
        throw new InvalidDataException("Missing catalog or source election.");

    if (rf == 5)
    {
        var held = initial[2];
        var groups = new HashSet<string>(StringComparer.Ordinal) { Group(reverse, "owner"), Group(reverse, "target"), Group(held, "owner"), Group(held, "target") };
        if (groups.Count != 4 || Number(held, "attempt") == 0 ||
            Number(Slot(trace[9], 2), "attempt") != Number(held, "attempt") || !string.Equals(Group(final[2], "owner"), Group(held, "target"), StringComparison.Ordinal))
            throw new InvalidDataException("Missing independent handoff.");
    }
}

static void CheckProofs(JsonElement[] trace)
{
    var a = Slot(trace[3], 0);
    var b = Slot(trace[6], 1);
    if (!string.Equals(Text(trace[2], "group"), Group(a, "target"), StringComparison.Ordinal) || !string.Equals(Group(a, "target"), Group(b, "target"), StringComparison.Ordinal) ||
        !Decided(a) || !Decided(b) || Number(a, "attempt") == Number(b, "attempt"))
        throw new InvalidDataException("Missing target election or distinct decisions.");

    foreach (var field in new[] { "freeze", "ready", "digest" })
    {
        if (string.Equals(Text(a, field), Text(b, field), StringComparison.Ordinal) || !string.Equals(Text(a, field), Text(Slot(trace[4], 0), field), StringComparison.Ordinal) ||
            !string.Equals(Text(b, field), Text(Slot(trace[7], 1), field), StringComparison.Ordinal))
            throw new InvalidDataException($"Mixed or changed {field}.");
    }
}

static void CheckWorker(JsonElement[] trace)
{
    var sibling = Slot(trace[2], 1);
    var published = Slot(trace[3], 1);
    if (!string.Equals(Text(trace[4], "group"), "cluster-catalog", StringComparison.Ordinal) || Number(trace[5], "catalogTerm") != Number(trace[4], "newTerm") ||
        !Decided(sibling) || !string.Equals(Group(published, "owner"), Group(sibling, "target"), StringComparison.Ordinal) || Number(published, "claim") != 0)
        throw new InvalidDataException("Missing sibling publication or catalog failover.");

    var held = Slot(trace[1], 0);
    var resumed = Slot(trace[5], 0);
    var final = Slot(trace[^1], 0);
    if (!Decided(held) || !Decided(resumed) || Number(held, "attempt") != Number(resumed, "attempt") ||
        !string.Equals(Text(held, "digest"), Text(resumed, "digest"), StringComparison.Ordinal) || !string.Equals(Text(held, "ready"), Text(resumed, "ready"), StringComparison.Ordinal) ||
        !string.Equals(Text(held, "freeze"), Text(resumed, "freeze"), StringComparison.Ordinal) || !string.Equals(Group(final, "owner"), Group(held, "target"), StringComparison.Ordinal) || Number(final, "claim") != 0)
        throw new InvalidDataException("Worker lost the held decision.");
}

static JsonElement Slot(JsonElement item, int index)
{
    return item.GetProperty("slots")[index];
}

static bool Decided(JsonElement slot)
{
    return slot.GetProperty("decided").GetBoolean();
}

static ulong Number(JsonElement item, string key)
{
    return item.GetProperty(key).GetUInt64();
}

static string Group(JsonElement slot, string key)
{
    return Guid.Parse(Text(slot, key)).ToString("N");
}

static string Text(JsonElement item, string key)
{
    return item.GetProperty(key).GetString() is { Length: > 0 } value
        ? value
        : throw new InvalidDataException($"Missing {key}.");
}
