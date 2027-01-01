using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;

namespace Squirix.RegisterTestKit;

/// <summary>Portable history artifacts that can be checked again without running the cluster.</summary>
internal static class RegisterHistoryFile
{
    private const int WriteBufferSize = 16 * 1024;

    /// <summary>Rechecks the exact captured history, independently of scheduler timing on a rerun.</summary>
    /// <param name="path">A recorded history or a synthetic version-one fixture.</param>
    /// <param name="cancellationToken">Cancellation token for reading and searching.</param>
    /// <returns>The complete check's violations.</returns>
    /// <exception cref="InvalidDataException">The artifact version is unsupported.</exception>
    internal static async Task<List<string>> CheckAsync(string path, CancellationToken cancellationToken)
    {
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
        using var document = JsonDocument.Parse(bytes);
        var root = document.RootElement;
        var version = root.GetProperty("version").GetInt32();
        if (version == 2)
        {
            var (capturedWrites, capturedReads) = DecodeCaptured(root, cancellationToken);
            return await RegisterHistory.CheckCapturedAsync(capturedWrites, capturedReads, cancellationToken).ConfigureAwait(false);
        }

        if (version != 1)
            throw new InvalidDataException("Unsupported register history version.");
        var writes = new List<RegisterWrite>();
        var reads = new List<RegisterRead>();
        foreach (var item in root.GetProperty("writes").EnumerateArray())
            writes.Add(new RegisterWrite(item[0].GetString()!, item[1].GetInt64(), item[2].GetInt64(), item[3].GetInt64(), item[4].GetBoolean()));
        foreach (var item in root.GetProperty("reads").EnumerateArray())
            reads.Add(new RegisterRead(item[0].GetString()!, item[1].GetInt64(), item[2].GetInt64(), item[3].GetInt64()));
        return await RegisterLinearizability.CheckAsync(writes, reads, cancellationToken).ConfigureAwait(false);
    }

    internal static (RegisterWrite[] Writes, RegisterRead[] Reads) DecodeCaptured(JsonElement root, CancellationToken token)
    {
        var keys = ReadKeys(root);
        var failed = root.GetProperty("failedReadCalls");
        var writes = root.GetProperty("writes");
        var reads = root.GetProperty("reads");
        var count = checked(2 * (writes.GetArrayLength() + reads.GetArrayLength() + failed.GetArrayLength()));
        ValidateHeader(root, keys, count, failed);

        var operations = new HashSet<Guid>();
        var events = new (long Time, Guid Client, string Key, bool Start)[count];
        var observed = new HashSet<string>(StringComparer.Ordinal);
        var confirmed = new HashSet<string>(StringComparer.Ordinal);
        var mutations = new List<RegisterWrite>();
        var observations = new List<RegisterRead>();
        foreach (var item in failed.EnumerateArray())
            _ = Validate(item, 3, 1, "fail");
        foreach (var item in writes.EnumerateArray())
        {
            var acked = item[4].GetBoolean();
            var stamp = Validate(item, 5, 2, acked ? "ok" : null);
            if (item[1].GetInt64() <= 0 || stamp.Operation[12] != '7' || stamp.Operation[16] is not ('8' or '9' or 'a' or 'b'))
                throw new InvalidDataException("Invalid register mutation.");
            if (acked)
                _ = confirmed.Add(item[0].GetString()!);
            mutations.Add(new RegisterWrite(item[0].GetString()!, item[1].GetInt64(), item[2].GetInt64(), item[3].GetInt64(), acked) { Stamp = stamp });
        }

        foreach (var item in reads.EnumerateArray())
        {
            var stamp = Validate(item, 4, 1, "ok");
            _ = observed.Add(item[0].GetString()!);
            observations.Add(new RegisterRead(item[0].GetString()!, item[1].GetInt64(), item[2].GetInt64(), item[3].GetInt64()) { Stamp = stamp });
        }

        ValidateClock(events);
        return confirmed.SetEquals(keys) && observed.SetEquals(keys)
            ? ([.. mutations], [.. observations])
            : throw new InvalidDataException("Every declared register needs a confirmed write and a successful read.");

        RegisterStamp Validate(JsonElement item, int position, int start, string? expected)
        {
            token.ThrowIfCancellationRequested();
            return ValidateEvidence(item, position, start, expected, keys, operations, events);
        }
    }

    internal static async Task SaveAfterAsync(Task running, Exception? controllerFailure, (string Path, RegisterHistory History) artifact, bool complete = true)
    {
        var primary = controllerFailure;
        try
        {
            await running.ConfigureAwait(false);
        }
        catch (Exception error) when (controllerFailure != null)
        {
            if (error is not OperationCanceledException && !ReferenceEquals(error, controllerFailure))
                controllerFailure.Data["ChaosWorkloadFailure"] = error;
        }
        catch (Exception error)
        {
            primary = error;
            throw;
        }
        finally
        {
            try
            {
                var scope = complete ? "complete" : "prefix";
                if (primary != null)
                    scope = "aborted";
                await SaveCoreAsync(artifact.Path, artifact.History, scope, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception error) when (primary != null && error is IOException or UnauthorizedAccessException)
            {
                primary.Data["ChaosHistorySaveFailure"] = error;
            }
        }
    }

    /// <summary>Writes a snapshot, including invocation/response timestamps and ambiguous outcomes.</summary>
    /// <param name="path">Destination file.</param>
    /// <param name="history">The recorded history.</param>
    /// <param name="cancellationToken">Cancellation token for the file write.</param>
    /// <param name="complete">Whether this is the full run instead of a prefix saved before recovery.</param>
    /// <returns>The pending write.</returns>
    internal static Task SaveAsync(string path, RegisterHistory history, CancellationToken cancellationToken, bool complete = true) =>
        SaveCoreAsync(path, history, complete ? "complete" : "prefix", cancellationToken);

    private static async ValueTask<long> FlushAsync(Utf8JsonWriter json, ArrayBufferWriter<byte> buffer, SafeFileHandle handle, long offset, CancellationToken cancellationToken)
    {
        await json.FlushAsync(cancellationToken).ConfigureAwait(false);
        await RandomAccess.WriteAsync(handle, buffer.WrittenMemory, offset, cancellationToken).ConfigureAwait(false);
        var end = offset + buffer.WrittenCount;
        buffer.ResetWrittenCount();
        return end;
    }

    private static HashSet<string> ReadKeys(JsonElement root)
    {
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in root.GetProperty("keys").EnumerateArray())
        {
            if (string.IsNullOrEmpty(field.GetString()) || !keys.Add(field.GetString()!))
                throw new InvalidDataException("Invalid declared register key.");
        }

        return keys;
    }

    private static async Task SaveAttemptsAsync(string path, string cache, RegisterWrite[] writes, CancellationToken cancellationToken)
    {
        await using var stream = File.Create(path + ".attempts.json");
        await using var evidence = new Utf8JsonWriter(stream);
        evidence.WriteStartArray();
        foreach (var write in writes)
        {
            RegisterAttempt.Validate(cache, in write);
            evidence.WriteStartObject();
            evidence.WriteString("Client", write.Stamp.Client);
            evidence.WriteString("Operation", write.Stamp.Operation);
            evidence.WriteString("Key", write.Key);
            evidence.WriteNumber("Value", write.Value);
            evidence.WriteNumber("Count", write.Attempts.Length);
            evidence.WriteStartArray("Attempts");
            foreach (var attempt in write.Attempts)
                JsonSerializer.Serialize(evidence, attempt, RegisterAttemptJsonContext.Default.RegisterAttempt);
            evidence.WriteEndArray();
            evidence.WriteEndObject();
        }

        evidence.WriteEndArray();
        await evidence.FlushAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task SaveCoreAsync(string path, RegisterHistory history, string scope, CancellationToken cancellationToken)
    {
        var (writes, reads, failedReads, failedCalls) = history.Snapshot();
        cancellationToken.ThrowIfCancellationRequested();
        using var handle = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.Read, FileOptions.Asynchronous);
        var buffer = new ArrayBufferWriter<byte>();
        var offset = 0L;
        await using var json = new Utf8JsonWriter(buffer);
        var captured = history.Namespace != null;
        WriteHeader(json, history, scope, captured);
        json.WriteNumber("failedReads", failedReads);
        json.WriteStartArray("failedReadCalls");
        foreach (var read in failedCalls)
        {
            WriteFailure(json, in read, captured);
            if (buffer.WrittenCount + json.BytesPending >= WriteBufferSize)
                offset = await FlushAsync(json, buffer, handle, offset, cancellationToken).ConfigureAwait(false);
        }

        json.WriteEndArray();
        json.WriteStartArray("writes");
        foreach (var write in writes)
        {
            Write(json, in write, captured);
            if (buffer.WrittenCount + json.BytesPending >= WriteBufferSize)
                offset = await FlushAsync(json, buffer, handle, offset, cancellationToken).ConfigureAwait(false);
        }

        json.WriteEndArray();
        json.WriteStartArray("reads");
        foreach (var read in reads)
        {
            json.WriteStartArray();
            json.WriteStringValue(read.Key);
            json.WriteNumberValue(read.Start);
            json.WriteNumberValue(read.End);
            json.WriteNumberValue(read.Observed);
            if (captured)
                Stamp(json, read.Stamp, "ok");
            json.WriteEndArray();
            if (buffer.WrittenCount + json.BytesPending >= WriteBufferSize)
                offset = await FlushAsync(json, buffer, handle, offset, cancellationToken).ConfigureAwait(false);
        }

        json.WriteEndArray();
        json.WriteEndObject();
        _ = await FlushAsync(json, buffer, handle, offset, cancellationToken).ConfigureAwait(false);
        if (captured && HasAttempts(writes))
            await SaveAttemptsAsync(path, history.Namespace!, writes, cancellationToken).ConfigureAwait(false);
    }

    private static bool HasAttempts(RegisterWrite[] writes)
    {
        foreach (var write in writes)
        {
            if (!write.Attempts.IsDefault)
                return true;
        }

        return false;
    }

    private static void Stamp(Utf8JsonWriter json, in RegisterStamp stamp, string outcome)
    {
        json.WriteStartArray();
        json.WriteStringValue(stamp.Client.ToString("N"));
        json.WriteStringValue(stamp.Operation);
        json.WriteNumberValue(stamp.Invocation);
        json.WriteNumberValue(stamp.Completion);
        json.WriteStringValue(outcome);
        json.WriteEndArray();
    }

    private static void ValidateClock((long Time, Guid Client, string Key, bool Start)[] events)
    {
        var active = new HashSet<(Guid Client, string Key)>();
        long previous = 0;
        foreach (var (time, client, key, start) in events)
        {
            var process = (client, key);
            if (time < previous || !(start ? active.Add(process) : active.Remove(process)))
                throw new InvalidDataException("Inconsistent observer clock or overlapping register process.");
            previous = time;
        }
    }

    private static RegisterStamp ValidateEvidence(
        JsonElement item,
        int position,
        int start,
        string? expected,
        HashSet<string> keys,
        HashSet<Guid> operations,
        (long Time, Guid Client, string Key, bool Start)[] events)
    {
        var stamp = item[position];
        var invoke = stamp[2].GetInt64();
        var complete = stamp[3].GetInt64();
        var outcome = stamp[4].GetString();
        var operation = stamp[1].GetString();
        if (stamp.GetArrayLength() != 5 || item.GetArrayLength() != position + 1 || !keys.Contains(item[0].GetString()!) || item[start].GetInt64() > item[start + 1].GetInt64() ||
            !Guid.TryParseExact(stamp[0].GetString(), "N", out var client) || client == Guid.Empty || !Guid.TryParseExact(operation, "N", out var id) || id == Guid.Empty ||
            !operations.Add(id) || invoke < 1 || complete <= invoke || complete > events.Length || events[invoke - 1].Client != Guid.Empty ||
            events[complete - 1].Client != Guid.Empty || (expected == null ? outcome is not ("fail" or "info") : !string.Equals(outcome, expected, StringComparison.Ordinal)))
            throw new InvalidDataException("Invalid register call evidence.");
        var key = item[0].GetString()!;
        events[invoke - 1] = (item[start].GetInt64(), client, key, true);
        events[complete - 1] = (item[start + 1].GetInt64(), client, key, false);
        return new RegisterStamp(client, operation, invoke, complete, string.Equals(outcome, "fail", StringComparison.Ordinal));
    }

    private static void ValidateHeader(JsonElement root, HashSet<string> keys, int count, JsonElement failed)
    {
        if (keys.Count == 0 || count == 0 || string.IsNullOrEmpty(root.GetProperty("namespace").GetString()) ||
            root.GetProperty("scope").GetString() is not ("complete" or "prefix") || root.GetProperty("initial").GetInt64() != 0 ||
            root.GetProperty("eventCount").GetInt64() != count || root.GetProperty("failedReads").GetInt32() != failed.GetArrayLength())
            throw new InvalidDataException("Incomplete register capture.");
    }

    private static void Write(Utf8JsonWriter json, in RegisterWrite write, bool captured)
    {
        json.WriteStartArray();
        json.WriteStringValue(write.Key);
        json.WriteNumberValue(write.Value);
        json.WriteNumberValue(write.Start);
        json.WriteNumberValue(write.End);
        json.WriteBooleanValue(write.Acked);
        if (captured)
        {
            var outcome = write.Stamp.Refused ? "fail" : "info";
            Stamp(json, write.Stamp, write.Acked ? "ok" : outcome);
        }

        json.WriteEndArray();
    }

    private static void WriteFailure(Utf8JsonWriter json, in RegisterRead read, bool captured)
    {
        json.WriteStartArray();
        json.WriteStringValue(read.Key);
        json.WriteNumberValue(read.Start);
        json.WriteNumberValue(read.End);
        if (captured)
            Stamp(json, read.Stamp, "fail");
        json.WriteEndArray();
    }

    private static void WriteHeader(Utf8JsonWriter json, RegisterHistory history, string scope, bool captured)
    {
        json.WriteStartObject();
        json.WriteNumber("version", captured ? 2 : 1);
        if (captured)
        {
            json.WriteString("namespace", history.Namespace);
            json.WriteString("scope", scope);
            json.WriteNumber("initial", 0);
            json.WriteNumber("eventCount", history.EventCount);
            json.WriteStartArray("keys");
            foreach (var key in history.Keys)
                json.WriteStringValue(key);
            json.WriteEndArray();
        }
    }
}
