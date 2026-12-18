using System;
using Squirix.Server.Acorin;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks construction guards for Acorin caches.</summary>
public sealed class NodeCacheConstructionTests
{
    /// <summary>Payload-backed caches reject value types that are not StoredValue.</summary>
    [Test]
    public void PayloadBackedCacheRejectsNonStoredValue()
    {
        using var payloads = PayloadStore.Create(NullLogger<PayloadStore>.Instance);
        _ = NodeExceptionAssert.For<NotSupportedException>().Throws(payloads, static payloads =>
            _ = new NodeCache<string>(TimeProvider.System, null, payloads: payloads));
    }
}
