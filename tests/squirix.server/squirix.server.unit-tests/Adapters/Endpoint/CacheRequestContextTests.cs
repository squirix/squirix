using System;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Adapters.Endpoint;

/// <summary>Checks routing and write ordering state on a single request.</summary>
public sealed class CacheRequestContextTests
{
    /// <summary>Only a routed RESP request requires the hinted group to be local.</summary>
    [Test]
    public async Task OnlyRespRequiresLocalGroup()
    {
        var direct = CreateDirectCall();
        var native = new CacheRequestContext { Path = "/native", DirectCall = direct };
        var resp = new CacheRequestContext { Path = "/resp", IsResp = true };

        _ = await Assert.That(native.RequiredLocalGroup).IsNull();
        _ = await Assert.That(resp.RequiredLocalGroup).IsNull();
        resp.DirectCall = direct;
        _ = await Assert.That(resp.RequiredLocalGroup).IsEqualTo(direct.Hint.GroupId);
    }

    /// <summary>Conflicting assignments must not erase a route or lose a pending write.</summary>
    [Test]
    public async Task RouteAndWriteCannotReplaceEachOther()
    {
        using var write = new SessionWrite(Task.CompletedTask, 1);
        var direct = CreateDirectCall();
        var routed = new CacheRequestContext { Path = "/direct", DirectCall = direct };
        var pipelined = new CacheRequestContext { Path = "/set", Write = write };

        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws((routed, write), static state => state.routed.Write = state.write);
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws((pipelined, direct), static state => state.pipelined.DirectCall = state.direct);
        _ = await Assert.That(ReferenceEquals(routed.DirectCall, direct)).IsTrue();
        _ = await Assert.That(routed.Write).IsNull();
        _ = await Assert.That(ReferenceEquals(pipelined.Write, write)).IsTrue();
        _ = await Assert.That(pipelined.DirectCall).IsNull();
    }

    private static ClusterDirectCall CreateDirectCall() => new() { Operation = BinaryOperation.SetEntry, Hint = new ClusterDirectHint("group", 1, 6) };
}
