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

    /// <summary>Suggests the next exclusive boundary for a committed claim with no pending interval.</summary>
    Plan = 12,

    /// <summary>Reads the durable prefix of the current source export.</summary>
    InspectSource = 13,

    /// <summary>Commits the source fence and attempts a zero-chunk seal after it applies.</summary>
    FreezeAndProbeEmpty = 14,

    /// <summary>Returns an exact source chunk digest for verified local staging.</summary>
    ReadChunkDigest = 15,

    /// <summary>Stages verified bytes from an independently retained local source log.</summary>
    StageLocalChunk = 16,

    /// <summary>Produces an invisible source image, or uses the ordinary freeze when pre-copy is unavailable.</summary>
    PrepareOrFreeze = 17,

    /// <summary>Opens the same applied source generation on the target.</summary>
    BeginPrecopyTarget = 18,

    /// <summary>Reads one chunk of the exact source pre-copy.</summary>
    ReadPrecopyChunk = 19,

    /// <summary>Stores an invisible provisional chunk on the target quorum.</summary>
    StagePrecopyChunk = 20,

    /// <summary>Checks the complete provisional image without authorizing cutover.</summary>
    SealPrecopyTarget = 21,

    /// <summary>Copies an exact matching provisional chunk into the final target WAL.</summary>
    StagePrecopiedChunk = 22,
}
