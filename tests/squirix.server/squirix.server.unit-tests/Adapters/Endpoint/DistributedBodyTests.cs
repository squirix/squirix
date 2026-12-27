using System.Threading.Tasks;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Adapters.Endpoint;

/// <summary>Checks request ownership across routing attempts.</summary>
public sealed class DistributedBodyTests : ServerUnitTestBase
{
    /// <summary>A retry cannot modify the first attempt's published envelope.</summary>
    [Test]
    public async Task RerouteCannotClaimBufferTwice()
    {
        var call = new CacheRequestContext { Path = "/cache/SetDistributed" };
        _ = await Assert.That(call.TakeDistributedBody()).IsNull();
        var body = new byte[512];
        call.SetDistributedBody(body);
        _ = await Assert.That(ReferenceEquals(body, call.TakeDistributedBody())).IsTrue();
        _ = await Assert.That(call.TakeDistributedBody()).IsNull();
    }
}
