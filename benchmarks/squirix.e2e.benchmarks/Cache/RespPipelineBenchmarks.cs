using System;
using System.Globalization;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;

namespace Squirix.E2EBenchmarks.Cache;

/// <summary>Measures RESP commands on a warmed loopback TCP connection.</summary>
public class RespPipelineBenchmarks
{
    private const int Depth = 16;
    private TestCluster<ClusterStartOptions>? _cluster;
    private TcpClient? _client;
    private NetworkStream? _stream;
    private byte[] _single = [];
    private byte[] _pipeline = [];
    private byte[] _reply = [];
    private byte[] _replies = [];
    private byte[] _received = [];

    /// <summary>Gets or sets the command.</summary>
    [Params("ECHO", "GET", "SET")]
    public string Command { get; set; } = string.Empty;

    /// <summary>Gets or sets the value size in bytes.</summary>
    [Params(1024, 4096)]
    public int ValueBytes { get; set; }

    /// <summary>Starts a node and seeds its key before timing.</summary>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        const string id = "resp-bench";
        var uri = new UriBuilder(ListenPortPool.EndToEndBenchmarks.HoldHttpUri()) { Scheme = "tcp" }.Uri;
        _cluster = TestCluster<ClusterStartOptions>.Create([new ClusterNode(id, uri)]);
        try
        {
            var host = await _cluster.StartNodeAsync(id, new ClusterStartOptions { EnableResp = true }, CancellationToken.None).ConfigureAwait(false);
            var endpoint = host.GetRespUri();
            if (endpoint is null)
                throw new InvalidOperationException("RESP connection unavailable.");
            _client = new TcpClient { NoDelay = true };
            await _client.ConnectAsync(endpoint.Host, endpoint.Port, CancellationToken.None).ConfigureAwait(false);
            _stream = _client.GetStream();
            var bulk = "$" + ValueBytes.ToString(CultureInfo.InvariantCulture) + "\r\n" + new string('v', ValueBytes) + "\r\n";
            var set = Encoding.ASCII.GetBytes("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n" + bulk);
            _single = Command switch
            {
                "ECHO" => Encoding.ASCII.GetBytes("*2\r\n$4\r\nECHO\r\n" + bulk),
                "GET" => Encoding.ASCII.GetBytes("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"),
                "SET" => set,
                _ => throw new InvalidOperationException("Unexpected RESP command."),
            };
            var ok = Encoding.ASCII.GetBytes("+OK\r\n");
            _reply = string.Equals(Command, "SET", StringComparison.Ordinal) ? ok : Encoding.ASCII.GetBytes(bulk);
            _pipeline = RepeatFrame(_single);
            _replies = RepeatFrame(_reply);
            _received = new byte[_replies.Length];
            await ExchangeAsync(set, ok).ConfigureAwait(false);
            await PipelineAsync().ConfigureAwait(false);
        }
        catch
        {
            await CleanupAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Measures one round trip per command.</summary>
    [Benchmark]
    public Task SingleAsync() => ExchangeAsync(_single, _reply);

    /// <summary>Measures per-command time for a pipeline of sixteen.</summary>
    [Benchmark(OperationsPerInvoke = Depth)]
    public Task PipelineAsync() => ExchangeAsync(_pipeline, _replies);

    /// <summary>Closes the client and stops the node.</summary>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        _client?.Dispose();
        if (_cluster != null)
            await _cluster.DisposeAsync().ConfigureAwait(false);
    }

    private static byte[] RepeatFrame(byte[] frame)
    {
        var bytes = new byte[Depth * frame.Length];
        for (var offset = 0; offset < bytes.Length; offset += frame.Length)
            frame.CopyTo(bytes, offset);
        return bytes;
    }

    private async Task ExchangeAsync(byte[] request, byte[] expected)
    {
        var stream = _stream;
        if (stream == null)
            throw new InvalidOperationException("RESP connection unavailable.");
        await stream.WriteAsync(request, CancellationToken.None).ConfigureAwait(false);
        var response = _received.AsMemory(0, expected.Length);
        await stream.ReadExactlyAsync(response, CancellationToken.None).ConfigureAwait(false);
        if (!response.Span.SequenceEqual(expected))
            throw new InvalidDataException("Unexpected RESP reply.");
    }
}
