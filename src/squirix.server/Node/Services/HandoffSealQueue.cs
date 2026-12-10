using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Collects independent empty seals while the first caller acquires the owning group's commit gate.</summary>
[ThreadSafe]
internal sealed class HandoffSealQueue
{
    internal const int MaximumItems = 8;
    internal const int MaximumBytes = 128 * 1024;

    private readonly Lock _sync = new();
    private Cohort? _pending;

    internal static int Charge(ReplicaTargetStageRecord seal) =>
        // The rest of the seal fits in 256 bytes including the worst-case stamps and boundary length prefixes.
        checked(256 + BoundaryBytes(seal.Intent.Lower) + BoundaryBytes(seal.Intent.Upper));

    internal (Cohort? Batch, int Offset, bool Leads) Join(ReplicaTargetStageRecord command, int bytes)
    {
        if (bytes > MaximumBytes)
            return (null, -1, false);

        lock (_sync)
        {
            var leads = _pending == null;
            var batch = _pending ??= new Cohort();
            var offset = batch.Commands.Count;
            if (offset >= MaximumItems || bytes > MaximumBytes - batch.Bytes)
                return (null, -1, false);

            batch.Commands.Add(command);
            batch.Bytes += bytes;
            return (batch, offset, leads);
        }
    }

    internal void Detach(Cohort batch)
    {
        lock (_sync)
        {
            if (ReferenceEquals(_pending, batch))
                _pending = null;
        }
    }

    private static int BoundaryBytes(HandoffBoundary? boundary) => boundary == null ? 0 : checked(boundary.Namespace.Length + boundary.Key.Length);

    internal sealed class Cohort
    {
        internal List<ReplicaTargetStageRecord> Commands { get; } = [];

        internal int Bytes { get; set; }

        internal TaskCompletionSource<ReplicaTargetStageState?[]> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
