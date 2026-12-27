using System;

namespace Squirix.RegisterTestKit;

internal readonly record struct RegisterStamp(Guid Client, string Operation, long Invocation, long Completion, bool Refused);
