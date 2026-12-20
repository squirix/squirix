using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Dispatches a single RESP command from a peer identified by the mutual TLS channel.</summary>
internal delegate Task<RespForwardReply> RespPeerDispatch(string peer, RespForwardFrame request, CancellationToken token);
