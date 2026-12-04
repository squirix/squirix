using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Cluster.Transport;

/// <summary>Executes an interval request after the peer listener establishes the caller's identity.</summary>
internal interface IHandoffPeerHandler
{
    Task<HandoffPeerReceipt?> ExecuteAsync(string peer, HandoffPeerRequest request, CancellationToken cancellationToken);
}
