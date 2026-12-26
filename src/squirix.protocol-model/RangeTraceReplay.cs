using System;
using System.Collections.Generic;
using JetBrains.Annotations;

namespace Squirix.ProtocolModel;

/// <summary>Replays a versioned stream in observation order. The first discrepancy terminates replay.</summary>
[UsedImplicitly]
internal static class RangeTraceReplay
{
    internal static RangeTraceFailure? Check<T>(RangeTraceManifest expected, IEnumerable<RangeTraceFrame<T>> frames, Func<T, bool> accept)
    {
        if (expected.Cluster == Guid.Empty || expected.Run == Guid.Empty || string.IsNullOrWhiteSpace(expected.Revision) || expected.Count <= 0 ||
            expected.RequiredFault is { Length: 0 })
            return new RangeTraceFailure(0, Guid.Empty, string.Empty, "Invalid manifest");

        long next = 1;
        var witnessed = expected.RequiredFault == null;
        foreach (var frame in frames)
        {
            if (frame == null)
                return new RangeTraceFailure(next, Guid.Empty, string.Empty, "Missing event");

            if (frame.Version != 1 || frame.Cluster != expected.Cluster || frame.Run != expected.Run ||
                !string.Equals(frame.Revision, expected.Revision, StringComparison.Ordinal) || frame.Position != next || next > expected.Count || frame.Event is not { } payload)
                return new RangeTraceFailure(next, frame.Attempt, frame.KeyDigest, "Invalid frame or sequence");

            if (!accept(payload))
                return new RangeTraceFailure(next, frame.Attempt, frame.KeyDigest, "Transition rejected");

            witnessed |= string.Equals(expected.RequiredFault, frame.WitnessedFault, StringComparison.Ordinal);
            next++;
        }

        var complete = next - 1 == expected.Count;
        var reason = complete ? "Missing fault witness" : "Truncated history";
        return complete && witnessed ? null : new RangeTraceFailure(next, Guid.Empty, string.Empty, reason);
    }
}
