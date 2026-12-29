namespace Squirix.Server.ClusterRuntime.Transport;

internal enum RangePeerAction : byte
{
    /// <summary>Read the current participant state.</summary>
    Read = 1,

    /// <summary>Append a participant record.</summary>
    Append = 2,

    /// <summary>Export the frozen interval.</summary>
    Export = 3,

    /// <summary>Compute a bounded batch.</summary>
    Plan = 4,

    /// <summary>The export exceeds the permitted size.</summary>
    ExportTooLarge = 5,

    /// <summary>The staged image exceeds its budget.</summary>
    StageTooLarge = 6,
}
