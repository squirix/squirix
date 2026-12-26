namespace Squirix.Server.Node.Services;

internal enum RangeConfidence
{
    /// <summary>Required observations are absent.</summary>
    Missing = 0,

    /// <summary>The observation no longer matches the current state.</summary>
    Stale = 1,

    /// <summary>The observation window recorded no demand.</summary>
    Idle = 2,

    /// <summary>The sample contains too few observations.</summary>
    Sparse = 3,

    /// <summary>The observations support a decision.</summary>
    Ready = 4,
}
