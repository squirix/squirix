using System;

namespace Squirix.ProtocolModel;

/// <summary>A physical member and its admitted incarnation.</summary>
internal readonly record struct RangeResponseVoter(Guid Node, ulong Incarnation);
