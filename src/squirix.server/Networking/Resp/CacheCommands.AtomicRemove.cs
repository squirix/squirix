using System.Threading.Tasks;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Networking.Resp;

internal sealed partial class CacheCommands
{
    private async ValueTask<Response> RemoveAtomicAsync(RequestReader request, CacheRequestContext call, bool asking)
    {
        if (_authority == null || request.Count - 1 > AtomicSlotContract.MaximumKeys)
            return Response.Arity;

        var remove = new AtomicRemoveRequest { CacheName = CacheName, OperationId = RpcOperationIdentity.New() };
        var slot = -1;
        for (var i = 1; i < request.Count; i++)
        {
            var key = ReadKey(request[i].Span);
            if (key == null)
                return InvalidKey;

            var next = RedisHashSlot.GetSlot(key);
            if (slot != -1 && slot != next)
                return CrossSlot;

            slot = next;
            remove.Keys.Add(key);
        }

        var route = await _authority.ResolveAsync(CacheName, remove.Keys[0], asking, call.RequestAborted).ConfigureAwait(false);
        for (var i = 1; i < remove.Keys.Count; i++)
        {
            var member = await _authority.ResolveAsync(CacheName, remove.Keys[i], asking, call.RequestAborted).ConfigureAwait(false);
            if (member != route)
                return RetrySlot;
        }

        if (route.Kind != RespSlotRouteKind.Local)
            return Redirect(in route);

        call.RequiredLocalGroup = route.LocalGroup;
        var deadline = new ServerDeadlineBudget(_clock, RpcAttemptTimeout.OperationDeadline, _clock.GetTimestamp());
        var context = new CacheRequestDispatcher.Request(call, deadline, Task.CompletedTask, ReportUnknownMutationOutcome: true);
        var result = await _dispatch.AtomicRemoveAsync(remove, in context).ConfigureAwait(false);
        return result.Status == FrameStatus.Ok && result.Payload is AtomicRemoveResponse response
            ? Response.Integer(response.Removed)
            : FromStatus(result.Status, (result.Payload as BinaryCallError)?.Detail, true);
    }
}
