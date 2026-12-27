using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.RegisterTestKit;
using Squirix.Server.TestKit.Hosting;

namespace Squirix.PerformanceTests.Support;

internal static class RegisterEffects
{
    internal static void Verify(RegisterWrite[] writes, List<RegisterEffectAudit.Effect> effects)
    {
        var pending = new Dictionary<string, RegisterWrite>(StringComparer.Ordinal);
        foreach (var write in writes)
            pending.Add(write.Stamp.Operation, write);

        foreach (var effect in CollectionsMarshal.AsSpan(effects))
        {
            if (!pending.Remove(effect.Operation, out var write) || write.Stamp.Refused || !string.Equals(write.Key, effect.Key, StringComparison.Ordinal) ||
                write.Value != effect.Value || string.IsNullOrEmpty(effect.Receipt))
                throw new InvalidDataException($"Unexpected or repeated register effect {effect.Operation} at {effect.Group}/{effect.Index}.");
        }

        foreach (var write in pending.Values)
        {
            if (write.Acked)
                throw new InvalidDataException($"Missing committed register effect {write.Stamp.Operation} for {write.Key}.");
        }
    }

    internal static async Task VerifyAsync(string path, string[] volumes, RegisterHistory history, CancellationToken token)
    {
        var effects = RegisterEffectAudit.Read(volumes, history.Namespace!, token);
        await File.WriteAllTextAsync(path, JsonSerializer.Serialize(effects, HistoryJsonContext.Default.Effects), token);
        Verify(history.Snapshot().Writes, effects);
    }

    internal static void VerifyCheckpoint(List<RegisterEffectAudit.Effect> checkpoint, List<RegisterEffectAudit.Effect> recovered)
    {
        var pending = new Dictionary<(string Group, ulong Index), RegisterEffectAudit.Effect>();
        var last = new Dictionary<string, ulong>(StringComparer.Ordinal);
        foreach (var effect in CollectionsMarshal.AsSpan(checkpoint))
        {
            pending.Add((effect.Group, effect.Index), effect);
            last[effect.Group] = Math.Max(last.GetValueOrDefault(effect.Group), effect.Index);
        }

        foreach (var effect in CollectionsMarshal.AsSpan(recovered))
        {
            if (effect.Index <= last.GetValueOrDefault(effect.Group) && (!pending.Remove((effect.Group, effect.Index), out var prior) || prior != effect))
                throw new InvalidDataException($"Changed committed register prefix at {effect.Group}/{effect.Index}.");
        }

        if (pending.Count != 0)
            throw new InvalidDataException($"Recovery lost {pending.Count} checkpointed register effects.");
    }
}
