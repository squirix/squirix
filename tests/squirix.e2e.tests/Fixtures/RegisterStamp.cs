using System;

namespace Squirix.E2ETests.Fixtures;

internal readonly record struct RegisterStamp(Guid Client, string Operation, long Invocation, long Completion, bool Refused);
