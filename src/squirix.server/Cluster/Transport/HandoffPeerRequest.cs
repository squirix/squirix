using System;
using System.IO;
using System.Runtime.CompilerServices;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Transport;

/// <summary>A bounded request for one step of the current interval named by the metadata catalog.</summary>
internal sealed class HandoffPeerRequest : WireMessage
{
    internal const int Limit = ImageChunkBytes;

    internal static WireParser<HandoffPeerRequest> Parser { get; } = new(Read);

    internal required HandoffPeerStep Step { get; init; }

    internal required Guid Cluster { get; init; }

    internal required HandoffInterval Intent { get; init; }

    internal HandoffLogPosition? Freeze { get; init; }

    internal HandoffLogPosition? Ready { get; init; }

    internal HandoffLogPosition? Activation { get; init; }

    internal ulong Decision { get; init; }

    internal int Sequence { get; init; }

    internal int PlanningBytes { get; init; }

    internal string? Digest { get; init; }

    internal ReadOnlyMemory<byte> Bytes { get; init; }

    internal bool ForSource => Step is HandoffPeerStep.Freeze or HandoffPeerStep.FreezeAndProbeEmpty or HandoffPeerStep.Capture or HandoffPeerStep.ReadChunk or HandoffPeerStep.ReadChunkDigest or
        HandoffPeerStep.PrepareOrFreeze or HandoffPeerStep.ReadPrecopyChunk or
        HandoffPeerStep.Retire or HandoffPeerStep.Release or HandoffPeerStep.AbortSource or HandoffPeerStep.Plan or HandoffPeerStep.InspectSource;

    internal override void Encode(ref WireWriter writer)
    {
        writer.Byte(Unsafe.BitCast<HandoffPeerStep, byte>(Step));
        WriteGuid(ref writer, Cluster);
        WriteIntent(ref writer, Intent);
        WriteOptionalPosition(ref writer, Freeze);
        WriteOptionalPosition(ref writer, Ready);
        WriteOptionalPosition(ref writer, Activation);
        writer.Unsigned(Decision);
        writer.Unsigned(ulong.CreateChecked(Sequence));
        writer.Text(Digest ?? string.Empty);
        writer.Bytes(Bytes);
        if (PlanningBytes != 0)
            writer.Unsigned(ulong.CreateChecked(PlanningBytes));
    }

    private static HandoffPeerRequest Read(ref WireReader reader)
    {
        var request = new HandoffPeerRequest
        {
            Step = WireEnum(ref reader),
            Cluster = ReadGuid(ref reader),
            Intent = ReadIntent(ref reader),
            Freeze = ReadOptionalPosition(ref reader),
            Ready = ReadOptionalPosition(ref reader),
            Activation = ReadOptionalPosition(ref reader),
            Decision = reader.Unsigned(),
            Sequence = int.CreateChecked(reader.Unsigned()),
            Digest = reader.Text(),
            Bytes = reader.Bytes(out _),
            PlanningBytes = reader.Remaining == 0 ? 0 : int.CreateChecked(reader.Unsigned()),
        };
        return request.IsValid() ? request : throw new InvalidDataException("Invalid handoff participant request.");
    }

    private static HandoffPeerStep WireEnum(ref WireReader reader)
    {
        var step = Unsafe.BitCast<byte, HandoffPeerStep>(reader.Byte());
        return step is >= HandoffPeerStep.Freeze and <= HandoffPeerStep.StagePrecopiedChunk
            ? step
            : throw new InvalidDataException("Unknown handoff participant action.");
    }

    private bool IsValid() => Cluster != Guid.Empty && ValidIntent() && Freeze?.IsValid() != false && Ready?.IsValid() != false &&
        Activation?.IsValid() != false && (PlanningBytes == 0 || Step == HandoffPeerStep.Plan) && Bytes.Length <= Limit && (Digest is not { Length: not 0 } || HasDigest()) && ValidContent();

    private bool ValidContent() => Step switch
    {
        HandoffPeerStep.Freeze or HandoffPeerStep.FreezeAndProbeEmpty or HandoffPeerStep.InspectTarget or HandoffPeerStep.InspectSource or HandoffPeerStep.PrepareOrFreeze => WithoutContent() && Freeze == null && Ready == null && Activation == null && Decision == 0,
        HandoffPeerStep.Plan => IsPlanRequest(),
        HandoffPeerStep.Capture or HandoffPeerStep.BeginPrecopyTarget => WithoutContent() && Freeze != null && Ready == null && Activation == null && Decision == 0,
        HandoffPeerStep.ReadChunk or HandoffPeerStep.ReadChunkDigest or HandoffPeerStep.ReadPrecopyChunk => IsChunkRead(),
        HandoffPeerStep.StageLocalChunk or HandoffPeerStep.StagePrecopiedChunk => IsLocalChunkRequest(),
        HandoffPeerStep.StageChunk or HandoffPeerStep.StagePrecopyChunk => !Bytes.IsEmpty && !HasDigest() && Freeze != null && Ready == null && Activation == null && Decision == 0,
        HandoffPeerStep.SealTarget or HandoffPeerStep.SealPrecopyTarget => Bytes.IsEmpty && HasDigest() && Freeze != null && Ready == null && Activation == null && Decision == 0,
        HandoffPeerStep.Activate or HandoffPeerStep.Release => IsImageCompletion(),
        HandoffPeerStep.Retire => WithoutContent() && Freeze != null && Ready != null && Activation != null && Decision > Intent.AttemptIndex,
        HandoffPeerStep.AbortSource or HandoffPeerStep.AbortTarget => WithoutContent() && Freeze == null && Ready == null && Activation == null &&
            Decision > Intent.AttemptIndex,
        _ => false,
    };

    private bool IsImageCompletion() =>
        Bytes.IsEmpty && HasDigest() && Freeze != null && Ready != null && Activation == null && Decision > Intent.AttemptIndex;

    private bool IsChunkRead() =>
        Bytes.IsEmpty && !HasDigest() && Freeze != null && Ready != null && Activation == null && Decision == 0;

    private bool IsLocalChunkRequest() =>
        Bytes.IsEmpty && HasDigest() && Freeze != null && Ready != null && Activation == null && Decision == 0;

    private bool IsPlanRequest() => Bytes.IsEmpty && !HasDigest() && Sequence is >= 0 and <= HandoffFields.MaximumPlannedKeys &&
        PlanningBytes is 0 or (>= ImageChunkBytes and <= ReplicaTransferOptions.EntryBatchTargetBytes) && Freeze == null && Ready == null && Activation == null && Decision == 0;

    private bool ValidIntent() => Step == HandoffPeerStep.Plan
        ? Intent.AttemptIndex == 0 && Intent.Upper == null && Intent.HasClaim()
        : Intent.IsValid();

    private bool WithoutContent() => Bytes.IsEmpty && !HasDigest() && Sequence == 0;

    private bool HasDigest() => Digest is { Length: 64 } && HandoffBoundary.IsHex(Digest);
}
