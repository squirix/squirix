using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Cluster.Transport;

/// <summary>Requests name an exact committed drain. Only a leader can supply its zero-reference barrier.</summary>
internal sealed class RangeRetirementFrame : WireMessage
{
    internal static WireParser<RangeRetirementFrame> Parser { get; } = new(Read);

    internal required RangeGroupLifecycleProof Value { get; init; }

    internal bool IsRequest => ValidIdentity() && Value.BarrierIndex == 0 && Value.BarrierTerm == 0;

    private bool IsProof => ValidIdentity() && Value.BarrierIndex > Value.Configuration && Value.BarrierTerm > 0;

    internal bool Matches(RangeRetirementFrame reply) =>
        IsRequest && reply.IsProof && reply.Value with { BarrierIndex = 0, BarrierTerm = 0 } == Value;

    internal CatalogGroupPlacement? Find(CatalogCheckpoint? state)
    {
        return !IsRequest || state?.Ranges == null || state.ClusterId != Value.Cluster || state.Revision != Value.Revision ||
            !RangeGroupLifecycle.IsDraining(state, Value.Group) || RangeGroupLifecycle.IsRetired(state, Value.Group) ||
            RangeGroupLifecycle.Referenced(state, Value.Group) ||
            state.Groups?.FindPlacement(Value.Group) is not { Proof: { } proof } placement ||
            placement.Learner is { Promotion: null } ||
            (placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex) != Value.Configuration
                ? null
                : placement;
    }

    internal override void Encode(ref WireWriter writer)
    {
        if (!IsRequest && !IsProof)
            throw new InvalidDataException("Invalid range retirement frame.");

        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte("R"u8[0]);
        writer.Boolean(IsProof);
        WriteGuid(ref writer, Value.Cluster);
        WriteGuid(ref writer, Value.Group);
        writer.Unsigned(Value.Revision);
        writer.Unsigned(Value.Configuration);
        if (IsProof)
        {
            writer.Unsigned(Value.BarrierIndex);
            writer.Unsigned(Value.BarrierTerm);
        }
    }

    private static RangeRetirementFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > 79 || !reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8) ||
            reader.Byte() != 1 || reader.Byte() != "R"u8[0])
            throw new InvalidDataException("Invalid range retirement envelope.");

        var reply = reader.Boolean();
        var frame = new RangeRetirementFrame
        {
            Value = new(
                ReadGuid(ref reader),
                ReadGuid(ref reader),
                reader.Unsigned(),
                reader.Unsigned(),
                reply ? reader.Unsigned() : 0,
                reply ? reader.Unsigned() : 0,
                0,
                0),
        };
        var invalid = reader.Remaining != 0 || !(reply ? frame.IsProof : frame.IsRequest);
        return invalid ? throw new InvalidDataException("Invalid range retirement position.") : frame;
    }

    private bool ValidIdentity() =>
        Value.Cluster != Guid.Empty && Value.Group != Guid.Empty && Value.Group != Guid.AllBitsSet &&
        Value.Revision > 0 && Value.Configuration > 0 && Value.Pending == 0 && Value.RetainedProofs == 0;
}
