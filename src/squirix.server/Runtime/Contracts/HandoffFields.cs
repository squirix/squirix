namespace Squirix.Server.Runtime.Contracts;

/// <summary>Bounds the image chunks and key batches of a range transfer.</summary>
internal static class HandoffFields
{
    internal const int ImageChunkBytes = 256 * 1024;
    internal const int MaximumPlannedKeys = 64;
}
