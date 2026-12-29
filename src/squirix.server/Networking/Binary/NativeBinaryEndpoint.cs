using System;
using System.IO;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Networking.Scurry;

namespace Squirix.Server.Networking.Binary;

/// <summary>Runs the cache protocol on sessions admitted by the node's public listener.</summary>
internal sealed class NativeBinaryEndpoint
{
    private readonly Func<SessionConnection, Task> _dispatch;
    private readonly IPEndPoint _local;
    private readonly Func<string> _nextConnectionId;

    internal NativeBinaryEndpoint(IServiceProvider services, IPEndPoint local, bool mutationReplay, Guid clusterId, Func<string> nextConnectionId)
    {
        _local = local;
        _nextConnectionId = nextConnectionId;
        _dispatch = SessionProtocol.Create(services, mutationReplay, clusterId);
    }

    internal async Task ServeAsync(Stream stream, IPEndPoint remote, CancellationToken graceful, CancellationToken abort)
    {
        var pipe = new StreamPipe(stream);
        using var connection = new SessionConnection(_nextConnectionId(), pipe, _local, remote, graceful, abort) { IsEncrypted = stream is SslStream { IsAuthenticated: true, IsEncrypted: true } };
        try
        {
            await _dispatch(connection).ConfigureAwait(false);
        }
        finally
        {
            await connection.CompleteTransportAsync().ConfigureAwait(false);
        }
    }

    internal sealed class StreamPipe : IDuplexPipe
    {
        private static readonly StreamPipeReaderOptions ReaderOptions = new(ReadPage.Pool, Frames.MaxBatchBytes, leaveOpen: true, useZeroByteReads: true);
        private static readonly StreamPipeWriterOptions WriterOptions = new(minimumBufferSize: Frames.MaxBatchBytes, leaveOpen: true);

        internal StreamPipe(Stream stream)
        {
            Input = PipeReader.Create(stream, ReaderOptions);
            Output = PipeWriter.Create(stream, WriterOptions);
        }

        public PipeReader Input { get; }

        public PipeWriter Output { get; }
    }
}
