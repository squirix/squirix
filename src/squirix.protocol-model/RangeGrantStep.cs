namespace Squirix.ProtocolModel;

/// <summary>Committed facts only. Lost replies and elections cannot create or revoke any of these facts.</summary>
internal enum RangeGrantStep
{
    Reserve = 1,
    Freeze = 2,
    Debit = 3,
    Seal = 4,
    Commit = 5,
    Abort = 6,
    Credit = 7,
    Refund = 8,
}
