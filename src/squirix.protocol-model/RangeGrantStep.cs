namespace Squirix.ProtocolModel;

/// <summary>Committed facts only. Lost replies and elections cannot create or revoke any of these facts.</summary>
internal enum RangeGrantStep
{
    /// <summary>Reserve grant units.</summary>
    Reserve = 1,

    /// <summary>Freeze the occupied key.</summary>
    Freeze = 2,

    /// <summary>Debit the donor.</summary>
    Debit = 3,

    /// <summary>Seal the transferred key.</summary>
    Seal = 4,

    /// <summary>Commit the transfer.</summary>
    Commit = 5,

    /// <summary>Cancel the transfer.</summary>
    Abort = 6,

    /// <summary>Credit the recipient.</summary>
    Credit = 7,

    /// <summary>Return debited units to the donor.</summary>
    Refund = 8,
}
