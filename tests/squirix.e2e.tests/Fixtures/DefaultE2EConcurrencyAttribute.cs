using System;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using TUnit.Core;
using TUnit.Core.Interfaces;

namespace Squirix.E2ETests.Fixtures;

/// <summary>Use the CPU count by default while allowing an explicit limit for process clusters.</summary>
[AttributeUsage(AttributeTargets.Assembly)]
internal sealed class DefaultE2EConcurrencyAttribute : Attribute, ITestRegisteredEventReceiver
{
    /// <inheritdoc />
    public ValueTask OnTestRegistered(TestRegisteredContext context)
    {
        context.SetParallelLimiter(new ServerProcessorCountLimit());
        return ValueTask.CompletedTask;
    }
}
