using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Node.Observability;

namespace Squirix.Server.ClusterRuntime;

internal interface IPeerDeadlineClient : IPeerClient
{
    Task<T> SendWithDeadlineAsync<T>(PeerOperation operation, WireMessage request, WireParser<T> parser, ServerDeadlineBudget? budget, CancellationToken cancellationToken)
        where T : WireMessage;
}
