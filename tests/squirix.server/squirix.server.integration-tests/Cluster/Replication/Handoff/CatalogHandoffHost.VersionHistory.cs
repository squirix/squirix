using System;
using System.Collections.Concurrent;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed partial class ParallelSlots
    {
        private sealed class VersionHistory
        {
            private readonly ConcurrentQueue<Attempt> _calls = new();
            private int _position;

            internal int Begin() => Interlocked.Increment(ref _position);

            internal void End(int start, string command, string operation, string result, string? value, ReadOnlyMemory<byte>? expected = null, ReadOnlyMemory<byte>? version = null)
            {
                var end = Begin();
                _calls.Enqueue(new Attempt(start, end, command, operation, result, value, Encode(expected), Encode(version)));
            }

            internal async Task<ReadOnlyMemory<byte>> ReadAsync(CacheWireClient client, string key, string value, CancellationToken token)
            {
                var start = Begin();
                var result = await client.GetEntryAsync(new GetEntryAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
                var version = await Assert.That(result.EntryVersion).IsNotNull();
                _ = await Assert.That(result.Entry?.Value?.StringValue).IsEqualTo(value);
                End(start, "GET", RpcOperationIdentity.New(), "value", result.Entry?.Value?.StringValue, version: version);
                return version;
            }

            internal async Task<bool> UpdateAsync(CacheWireClient client, UpdateAsyncRequest request, CancellationToken token)
            {
                var start = Begin();
                var updated = (await client.UpdateAsync(request, cancellationToken: token)).Updated;
                End(start, "CAS", request.OperationId, updated ? "ack" : "exists", request.Entry?.Value?.StringValue, request.ExpectedVersion);
                return updated;
            }

            internal async Task RaceAsync(Uri address, string key, ReadOnlyMemory<byte> version, CancellationToken token)
            {
                using var left = CreateBinaryChannel(address);
                using var right = CreateBinaryChannel(address);
                var a = new CacheWireClient(left);
                var b = new CacheWireClient(right);
                var updates = await Task.WhenAll(UpdateAsync(a, Change("left"), token), UpdateAsync(b, Change("right"), token));
                _ = await Assert.That(updates[0] ^ updates[1]).IsTrue();
                var winner = updates[0] ? "left" : "right";
                var old = await ReadAsync(a, key, winner, token);
                var deletion = new RemoveAsyncRequest { CacheName = "default", Key = key, OperationId = RpcOperationIdentity.New() };
                var start = Begin();
                _ = await Assert.That((await a.RemoveAsync(deletion, cancellationToken: token)).Removed).IsTrue();
                End(start, "DELETE", deletion.OperationId, "ack", null);
                var adds = await Task.WhenAll(AddAsync(a, key, winner, token), AddAsync(b, key, winner, token));
                _ = await Assert.That(adds[0] ^ adds[1]).IsTrue();
                var stale = Change("forbidden");
                stale.ExpectedVersion = old;
                _ = await Assert.That(await UpdateAsync(a, stale, token)).IsFalse();
                var current = await ReadAsync(b, key, winner, token);
                _ = await Assert.That(current.Span.SequenceEqual(old.Span)).IsFalse();
                return;

                UpdateAsyncRequest Change(string value)
                {
                    return new UpdateAsyncRequest
                    {
                        CacheName = "default",
                        Key = key,
                        OperationId = RpcOperationIdentity.New(),
                        ExpectedVersion = version,
                        Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
                    };
                }
            }

            internal async Task SaveAsync(int replicas, string key, (ulong Index, ulong Term, ulong Next) recovery, CancellationToken token)
            {
                var directory = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS");
                if (string.IsNullOrWhiteSpace(directory))
                    return;

                await using var stream = File.Open(Path.Join(directory, $"versioned-rf{replicas}.jsonl"), FileMode.CreateNew, FileAccess.Write);
                await using var writer = new Utf8JsonWriter(stream);
                writer.WriteStartObject();
                writer.WriteNumber("replicas", replicas);
                writer.WriteNumber("checkpoint", recovery.Index);
                writer.WriteNumber("beforeRestart", recovery.Term);
                writer.WriteNumber("afterRestart", recovery.Next);
                writer.WriteNumber("position", _position + 1);
                writer.WriteStartArray("clients");
                foreach (var call in _calls)
                {
                    writer.WriteStartObject();
                    writer.WriteString("cache", "default");
                    writer.WriteString("key", key);
                    writer.WriteNumber("invoked", call.Start);
                    writer.WriteNumber("completed", call.End);
                    writer.WriteString("command", call.Command);
                    writer.WriteString("operation", call.Operation);
                    writer.WriteString("result", call.Result);
                    writer.WriteString("value", call.Value);
                    writer.WriteString("expected", call.Expected);
                    writer.WriteString("token", call.Version);
                    writer.WriteEndObject();
                }

                writer.WriteEndArray();
                writer.WriteEndObject();
                await writer.FlushAsync(token);
            }

            private static string? Encode(ReadOnlyMemory<byte>? bytes) => bytes is { } data ? Convert.ToBase64String(data.Span) : null;

            private async Task<bool> AddAsync(CacheWireClient client, string key, string value, CancellationToken token)
            {
                var request = new TryAddEntryAsyncRequest
                {
                    CacheName = "default",
                    Key = key,
                    OperationId = RpcOperationIdentity.New(),
                    Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
                };
                var start = Begin();
                var added = (await client.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added;
                End(start, "ADD", request.OperationId, added ? "ack" : "exists", value);
                return added;
            }

            private sealed record Attempt(int Start, int End, string Command, string Operation, string Result, string? Value, string? Expected, string? Version);
        }
    }
}
