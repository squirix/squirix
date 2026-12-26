using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Threading;
using Squirix.ProtocolModel;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private sealed class ClientHistory
    {
        private readonly List<Observation> _completed = [];
        private readonly SlotRangeTrace _model;
        private readonly Func<string, int> _resolve;
        private readonly Lock _sync = new();
        private long _sequence;

        internal ClientHistory(SlotRangeTrace model, Func<string, int> resolve)
        {
            _model = model;
            _resolve = resolve;
        }

        internal Call Begin(Authority endpoint, ulong epoch, string protocol, string command, string key)
        {
            var slot = _resolve(key);
            var group = Guid.ParseExact(endpoint.Committer.GroupId, "N");
            var operation = new SlotClientOperation(
                slot,
                group,
                epoch,
                _model.Current(slot).Attempt,
                string.Equals(command, "ADD", StringComparison.Ordinal) ? "default" : CursorWire.Cache,
                key,
                command,
                string.Empty,
                null);
            var address = string.Equals(protocol, "RESP", StringComparison.Ordinal) ? CursorWire.RespEndpoint(endpoint.App) : endpoint.Address;
            return new Call(this, Interlocked.Increment(ref _sequence), address, endpoint.Term, protocol, operation);
        }

        internal void Drain(Utf8JsonWriter writer)
        {
            lock (_sync)
            {
                writer.WriteNumber("position", Interlocked.Increment(ref _sequence));
                writer.WriteStartArray("clients");
                foreach (var observation in CollectionsMarshal.AsSpan(_completed))
                {
                    var call = observation.Request;
                    var operation = observation.Operation;
                    writer.WriteStartObject();
                    writer.WriteNumber("invoked", call.Invoked);
                    writer.WriteNumber("completed", observation.Completed);
                    writer.WriteString("endpoint", call.Address.AbsoluteUri);
                    writer.WriteNumber("term", call.Term);
                    writer.WriteString("protocol", call.Protocol);
                    writer.WriteNumber("slot", operation.Slot);
                    writer.WriteString("group", operation.Group);
                    writer.WriteNumber("epoch", operation.Epoch);
                    writer.WriteNumber("attempt", operation.Attempt);
                    writer.WriteString("cache", operation.Cache);
                    writer.WriteString("key", operation.Key);
                    writer.WriteString("command", operation.Command);
                    writer.WriteString("result", operation.Result);
                    writer.WriteString("value", operation.Value);
                    writer.WriteEndObject();
                }

                writer.WriteEndArray();
                _completed.Clear();
            }
        }

        private void Complete(Call call, string result, string? value)
        {
            lock (_sync)
            {
                var completed = Interlocked.Increment(ref _sequence);
                var operation = call.Operation with { Result = result, Value = value };
                if (!_model.AcceptClient(operation))
                {
                    throw new InvalidOperationException(
                        $"Client divergence at {call.Invoked}..{completed} {call.Protocol} {call.Address} term={call.Term} {operation} expected={_model.Current(operation.Slot)}");
                }

                _completed.Add(new Observation(call, completed, operation));
            }
        }

        internal sealed record Call(ClientHistory History, long Invoked, Uri Address, ulong Term, string Protocol, SlotClientOperation Operation)
        {
            internal void Complete(string result, string? value = null) => History.Complete(this, result, value);
        }

        private sealed record Observation(Call Request, long Completed, SlotClientOperation Operation);
    }
}
