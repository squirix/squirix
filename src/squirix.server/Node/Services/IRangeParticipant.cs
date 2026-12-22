using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Applies range effects under the group driver lease before exposing a recovered boundary.</summary>
internal interface IRangeParticipant
{
    bool Authorizes(RangeTransferRecord record);

    ReadOnlyMemory<byte> Capture(ulong applied) => default;

    ReadOnlyMemory<byte> CaptureForTransfer(ulong applied) => Capture(applied);

    ValueTask<RangeServingPrefix> ApplyAsync(RangeTransferRecord record, CancellationToken token, ulong replayThrough = 0);

    ValueTask<RangeServingPrefix?> RestoreAsync(IFollowerLog log, ulong appliedIndex, CancellationToken token);

    ValueTask<RangeServingPrefix?> AdvanceAsync(HandoffLogPosition applied, ReplicaVotingRecord? voting, CancellationToken token);
}
