using System;

namespace Squirix.Server.Runtime.Contracts;

internal readonly record struct RangeGrantResult(Guid Attempt, Guid Group, HandoffLogPosition Position, bool Refused);
