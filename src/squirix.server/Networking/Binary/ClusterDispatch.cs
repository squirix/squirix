using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;

namespace Squirix.Server.Networking.Binary;

internal delegate ValueTask<BinaryResponse> ClusterDispatch(BinaryOperation operation, ReadOnlyMemory<byte> body, SessionConnection connection, CancellationToken token);
