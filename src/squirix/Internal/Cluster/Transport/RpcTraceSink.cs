#if SQUIRIX_RPC_TRACE
using System;
using System.Net.Sockets;
using System.Runtime.CompilerServices;

namespace Squirix.Internal.Cluster.Transport;

internal static class RpcTraceSink
{
    internal static void Record(TcpClient socket, string stage, int id, long value) =>
        (AppContext.GetData("Squirix.RpcTrace") as Action<string, int, int, long>)?.Invoke(stage, RuntimeHelpers.GetHashCode(socket), id, value);
}
#endif
