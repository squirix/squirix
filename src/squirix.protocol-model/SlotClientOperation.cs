using System;

namespace Squirix.ProtocolModel;

internal sealed record SlotClientOperation(
    int Slot,
    Guid Group,
    ulong Epoch,
    ulong Attempt,
    string Cache,
    string Key,
    string Command,
    string Result,
    string? Value);
