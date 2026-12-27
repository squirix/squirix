using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Dispatches a single RESP command from a peer identified by the mutual TLS channel.</summary>
/// <param name="peer">The authenticated peer identifier.</param>
/// <param name="request">The forwarded RESP command.</param>
/// <param name="token">Cancels the request.</param>
/// <returns>The reply to forward to the requesting peer.</returns>
internal delegate Task<RespForwardReply> RespPeerDispatch(string peer, RespForwardFrame request, CancellationToken token);
