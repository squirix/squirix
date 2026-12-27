using System;

namespace Squirix.ProtocolModel;

internal sealed record RangeTraceFailure(long Position, Guid Attempt, string KeyDigest, string Reason);
