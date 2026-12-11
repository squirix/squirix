# Squirix Benchmark

`squirix-bench` measures throughput and client-observed p50 and p99 latency against a running Squirix server through the public .NET client.

Build and run from the repository root with .NET 10 or later and the SDK selected by `global.json`.

```sh
dotnet run --project tools/squirix.benchmark/Squirix.Benchmark.csproj -c Release -- tcp://localhost:5001 benchmark get 10000 16
```

Pass a `tcp://` or `https://` endpoint, a cache name and `get` or `set`. The optional operation count
defaults to 10,000 (maximum 1,000,000). Concurrency defaults to 16 (maximum 256). Set `SQUIRIX_BENCH_BEARER_TOKEN` if the server requires a token.

The tool seeds one uniquely named key per worker outside the timed phase. The workload uses 256-byte values and waits for each response before sending the next
request from that worker. Use a dedicated test cache. Benchmark keys expire after one hour and can be evicted under cache pressure.

The project packs as the `squirix.benchmark` .NET tool. To install a local build, use the package directory from `dotnet pack` as an additional source.
