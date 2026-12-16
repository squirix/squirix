namespace Squirix.Server.Storage.Replication;

/// <summary>Orders the invisible target copy of a source interval.</summary>
internal enum ReplicaTargetStageAction
{
    /// <summary>Commits one bounded chunk in stream order.</summary>
    Chunk = 1,

    /// <summary>Commits the exact finished manifest after all chunks.</summary>
    Seal = 2,

    /// <summary>Records that the committed catalog abort retired this staging attempt.</summary>
    Abort = 3,

    /// <summary>Activates the exact sealed image chosen by the committed catalog decision.</summary>
    Activate = 4,

    /// <summary>Releases the frozen source image after that source retired the exact activated interval.</summary>
    ReleaseSource = 5,

    /// <summary>Pins the applied source generation and launches an invisible pre-copy.</summary>
    BeginPrecopy = 6,

    /// <summary>Persists bytes from the pinned pre-copy generation.</summary>
    PrecopyChunk = 7,

    /// <summary>Seals the reusable bytes without granting serving authority.</summary>
    PrecopySeal = 8,
}
