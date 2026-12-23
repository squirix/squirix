namespace Squirix.ProtocolModel;

internal enum GeometryAction
{
    /// <summary>Divide a range.</summary>
    Split = 1,

    /// <summary>Combine adjacent ranges.</summary>
    Merge = 2,

    /// <summary>Transfer ownership.</summary>
    Move = 3,
}
