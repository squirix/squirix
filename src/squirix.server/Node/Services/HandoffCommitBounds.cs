using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Bounds the size of a collected Raft handoff proposal.</summary>
internal static class HandoffCommitBounds
{
    internal const int MaximumItems = 8;
    internal const int MaximumBytes = 128 * 1024;

    /// <summary>Upper-bounds the encoded size of a handoff control record.</summary>
    /// <param name="lower">The lower key boundary, if present.</param>
    /// <param name="upper">The upper key boundary, if present.</param>
    /// <returns>The maximum serialized size in bytes.</returns>
    internal static int Charge(HandoffBoundary? lower, HandoffBoundary? upper) =>
        checked(384 + BoundaryBytes(lower) + BoundaryBytes(upper));

    private static int BoundaryBytes(HandoffBoundary? boundary) => boundary == null ? 0 : checked(boundary.Namespace.Length + boundary.Key.Length);
}
