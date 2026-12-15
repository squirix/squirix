using System;

namespace Squirix.ProtocolModel;

/// <summary>Observed catalog authority and unfinished handoff progress for a slot.</summary>
/// <param name="Slot">Redis slot number.</param>
/// <param name="Owner">Currently advertised owner.</param>
/// <param name="Epoch">Current owner epoch.</param>
/// <param name="Claim">Reservation position or zero.</param>
/// <param name="Cursor">Last advanced cursor revision or zero.</param>
/// <param name="Attempt">Current batch position or zero.</param>
/// <param name="Decided">Whether the active attempt has a commit decision.</param>
public sealed record SlotRangeObservation(int Slot, Guid Owner, ulong Epoch, ulong Claim, ulong Cursor, ulong Attempt, bool Decided);
