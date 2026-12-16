using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>The data authority of the requested Redis slot and full key.</summary>
internal interface IRespSlotAuthority
{
    ValueTask<RespSlotRoute> ResolveAsync(string cache, string key, bool asking, CancellationToken cancellationToken);
}
