using System;
using System.IO.Pipelines;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Networking.Binary;

namespace Squirix.Server.UnitTests.Hosting;

internal static class ConnectionPrefaceTransport
{
    internal sealed class ProbeConnection : IAsyncDisposable
    {
        internal ProbeConnection(PipeOptions? inputOptions = null)
        {
            Incoming = new Pipe(inputOptions ?? PipeOptions.Default);
            Transport = new TransportPipe(Incoming.Reader, Outgoing.Writer);
            Native = new SessionConnection("preface", Transport, null, null, CancellationToken.None, CancellationToken.None);
        }

        internal bool Aborted => Native.ConnectionClosed.IsCancellationRequested;

        internal CancellationToken ConnectionClosed => Native.ConnectionClosed;

        internal Pipe Incoming { get; }

        internal SessionConnection Native { get; }

        internal Pipe Outgoing { get; } = new();

        internal IDuplexPipe Transport { get; set; }

        public async ValueTask DisposeAsync()
        {
            await Incoming.Writer.CompleteAsync();
            await Incoming.Reader.CompleteAsync();
            await Outgoing.Writer.CompleteAsync();
            await Outgoing.Reader.CompleteAsync();
            Native.Dispose();
        }

        internal void Abort() => Native.Abort();
    }

    internal sealed class TransportPipe : IDuplexPipe
    {
        internal TransportPipe(PipeReader input, PipeWriter output)
        {
            Input = input;
            Output = output;
        }

        public PipeReader Input { get; }

        public PipeWriter Output { get; }
    }
}
