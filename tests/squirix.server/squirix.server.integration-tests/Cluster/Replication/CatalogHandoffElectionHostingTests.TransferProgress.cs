using System;
using System.Diagnostics;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private sealed class TransferProgress
    {
        private readonly Stopwatch _elapsed = Stopwatch.StartNew();
        private string _phase = "initial";
        private string? _lastRetry;
        private string? _source;
        private string? _target;
        private long _phaseStart;
        private long _exportMs;
        private long _appendMs;
        private long _bytes;
        private int _exports;
        private int _retries;
        private int _nextChunk;

        public override string ToString() =>
            $"phase={_phase} phaseMs={_elapsed.ElapsedMilliseconds - _phaseStart} exports={_exports} exportMs={_exportMs} " +
            $"bytes={_bytes} nextChunk={_nextChunk} appendMs={_appendMs} source={_source} target={_target} retries={_retries} lastRetry={_lastRetry ?? "none"}";

        internal void Retry(ulong revision, Exception error)
        {
            _retries++;
            _lastRetry = RangeHandoffEvents.DescribeRetry(_phase, revision, error);
        }

        internal RangeHandoffDriver.Peers Track(RangeHandoffDriver.Peers peers) => peers with
        {
            ReadAsync = async (group, id, token) =>
            {
                var record = await peers.ReadAsync(group, id, token);
                var status = record == null ? "absent" : $"{record.Step}/{record.Sequence}@{record.Position.Index}";
                if (group == id.Target)
                    _target = status;
                else
                    _source = status;
                return record;
            },
            ExportAsync = async (freeze, token) =>
            {
                Begin("export");
                _exports++;
                var stream = await peers.ExportAsync(freeze, token);
                _exportMs += _elapsed.ElapsedMilliseconds - _phaseStart;
                _bytes = stream.Length;
                Begin("copy");
                return stream;
            },
            AppendAsync = async (record, precopy, token) =>
            {
                Begin(record.Step == RangeTransferStep.Chunk ? $"chunk-{record.Sequence}" : $"append-{record.Step}");
                var receipt = await peers.AppendAsync(record, precopy, token);
                _appendMs += _elapsed.ElapsedMilliseconds - _phaseStart;
                if (record.Step == RangeTransferStep.Chunk)
                    _nextChunk = record.Sequence + 1;
                Begin("after-append");
                return receipt;
            },
            DecideAsync = async (command, token) =>
            {
                Begin($"catalog-{command.Range?.Action}");
                var state = await peers.DecideAsync(command, token);
                Begin("after-decision");
                return state;
            },
        };

        internal void Begin(string phase)
        {
            _phase = phase;
            _phaseStart = _elapsed.ElapsedMilliseconds;
        }
    }
}
