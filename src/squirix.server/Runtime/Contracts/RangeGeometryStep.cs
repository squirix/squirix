namespace Squirix.Server.Runtime.Contracts;

internal enum RangeGeometryStep : byte
{
    /// <summary>Close the prior layout to new operations.</summary>
    Fence = 1,

    /// <summary>Apply the committed layout.</summary>
    Apply = 2,

    /// <summary>Release the completed reservation.</summary>
    Release = 3,

    /// <summary>Cancel the pending transition.</summary>
    Abort = 4,
}
