using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

/// <summary>Expected identity and size are supplied by the independent schedule, never inferred from the last observed record.</summary>
internal sealed record RangeTraceManifest(Guid Cluster, Guid Run, string Revision, int Count, string? RequiredFault);

internal sealed record RangeTraceFrame<T>(
    int Version,
    Guid Cluster,
    Guid Run,
    string Revision,
    int Position,
    Guid Attempt,
    string KeyDigest,
    string? WitnessedFault,
    T Event);

internal sealed record RangeTraceFailure(long Position, Guid Attempt, string KeyDigest, string Reason);

/// <summary>Replays a versioned stream in observation order. The first discrepancy terminates replay.</summary>
internal static class RangeTraceReplay
{
    internal static RangeTraceFailure? Check<T>(
        RangeTraceManifest expected,
        IEnumerable<RangeTraceFrame<T>> frames,
        Func<T, bool> accept)
    {
        if (expected.Cluster == Guid.Empty || expected.Run == Guid.Empty || string.IsNullOrWhiteSpace(expected.Revision) ||
            expected.Count <= 0 || expected.RequiredFault is { Length: 0 })
            return new(0, Guid.Empty, string.Empty, "Invalid manifest");

        long next = 1;
        var witnessed = expected.RequiredFault == null;
        foreach (var frame in frames)
        {
            if (frame == null)
                return new(next, Guid.Empty, string.Empty, "Missing event");

            if (frame.Version != 1 || frame.Cluster != expected.Cluster || frame.Run != expected.Run ||
                frame.Revision != expected.Revision || frame.Position != next || next > expected.Count || frame.Event == null)
                return new(next, frame.Attempt, frame.KeyDigest, "Invalid frame or sequence");

            if (!accept(frame.Event))
                return new(next, frame.Attempt, frame.KeyDigest, "Transition rejected");

            witnessed |= expected.RequiredFault == frame.WitnessedFault;
            next++;
        }

        if (next - 1 != expected.Count)
            return new(next, Guid.Empty, string.Empty, "Truncated history");

        return witnessed ? null : new(next, Guid.Empty, string.Empty, "Missing fault witness");
    }
}
