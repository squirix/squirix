using System.Threading;

namespace Squirix.Server.Runtime.Contracts;

internal interface IRangeObservationPeer
{
    RangeObservationFrame? Observe(string peer, RangeObservationFrame request, CancellationToken token);
}
