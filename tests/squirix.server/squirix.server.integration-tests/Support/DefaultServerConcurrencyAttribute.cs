using System;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using TUnit.Core;
using TUnit.Core.Interfaces;

namespace Squirix.Server.IntegrationTests.Support;

/// <summary>Applies the processor limit to tests without an explicit fixture or method limit.</summary>
[AttributeUsage(AttributeTargets.Assembly)]
internal sealed class DefaultServerConcurrencyAttribute : Attribute, ITestRegisteredEventReceiver
{
    /// <inheritdoc />
    public ValueTask OnTestRegistered(TestRegisteredContext context)
    {
        // An explicit assembly limiter can overwrite the fixture limiter during registration.
        context.SetParallelLimiter(new ServerProcessorCountLimit());
        return ValueTask.CompletedTask;
    }
}
