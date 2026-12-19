using System;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks construction guards for Acorin caches.</summary>
public sealed class NodeCacheConstructionTests
{
    /// <summary>Payload-backed caches reject value types that are not SlotValue.</summary>
    [Test]
    public void PayloadBackedCacheRejectsNonStoredValue()
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        _ = NodeExceptionAssert.For<NotSupportedException>().Throws(payloads, static payloads => _ = new NodeCache<string>(TimeProvider.System, null, payloads: payloads));
    }
}
