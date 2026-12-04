namespace Squirix.Server.Cluster.Transport;

/// <summary>The participant action of a catalog-authorized handoff request.</summary>
internal enum HandoffPeerStep : byte
{
    /// <summary>Commits the exact source fence.</summary>
    Freeze = 1,

    /// <summary>Seals the frozen source image.</summary>
    Capture = 2,

    /// <summary>Reads a retained source chunk by its ordinal.</summary>
    ReadChunk = 3,

    /// <summary>Commits one target chunk.</summary>
    StageChunk = 4,

    /// <summary>Commits proof of the complete staged image.</summary>
    SealTarget = 5,

    /// <summary>Applies and flushes the exact committed target image.</summary>
    Activate = 6,

    /// <summary>Retires the source range after target activation.</summary>
    Retire = 7,

    /// <summary>Releases the retained source image.</summary>
    Release = 8,

    /// <summary>Clears the source image and releases its undecided fence.</summary>
    AbortSource = 9,

    /// <summary>Discards an undecided target image.</summary>
    AbortTarget = 10,

    /// <summary>Reads the target position and staged digest.</summary>
    InspectTarget = 11,
}
