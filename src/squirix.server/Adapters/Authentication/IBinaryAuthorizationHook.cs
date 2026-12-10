using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;

namespace Squirix.Server.Adapters.Authentication;

/// <summary>Authorizes a request on its connection's receive path.</summary>
/// <remarks>Return promptly. Implementations that wait for I/O must return an incomplete task so the reader can process subsequent frames.</remarks>
internal interface IBinaryAuthorizationHook
{
    ValueTask<FrameStatus> AuthorizeAsync(CacheRequestContext request);
}
