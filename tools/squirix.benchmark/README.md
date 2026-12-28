# Squirix Benchmark

`squirix-bench` measures throughput and client-observed p50 and p99 latency against a running Squirix server through the public .NET client.

Build and run from the repository root with .NET 10 or later and the SDK selected by `global.json`.

```sh
dotnet run --project tools/squirix.benchmark/Squirix.Benchmark.csproj -c Release -- tcp://localhost:5001 benchmark get 10000 16
```

Pass a `tcp://` or `https://` endpoint, a cache name and `get` or `set`. The optional operation count
defaults to 10,000 (maximum 1,000,000). Concurrency defaults to 16 (maximum 256). Set `SQUIRIX_BENCH_BEARER_TOKEN` if the server requires a token.

For a timed run, pass `--duration` in whole seconds and set concurrency with `--concurrency`. `--warmup` works with either mode, defaults to zero seconds,
and excludes warmup operations from the report. Both time options are limited to 3,600 seconds. Requests already in flight at the end of a phase finish before
the next phase starts or the report is printed. The report counts completed measured operations and estimates percentiles from a bounded histogram.

```sh
squirix-bench tcp://localhost:5001 benchmark get --duration 30 --warmup 5 --concurrency 16
squirix-bench redis://localhost:6379 benchmark set 10000 16 --warmup 5
```

Use `redis://` for plaintext RESP or `rediss://` for RESP over TLS, with an explicit port. RESP uses database 0 and includes the `<cache>` argument in the
key prefix. `SQUIRIX_BENCH_BEARER_TOKEN` is sent as the RESP AUTH password when set.

The tool seeds one uniquely named key per worker. The workload uses 256-byte values and waits for each response before sending the next request from that worker.
Use a dedicated test cache. Key expiration is one hour plus any configured warmup and measurement time. Cache pressure can evict keys earlier.

The project packs as the `squirix.benchmark` .NET tool. To install a local build, use the package directory from `dotnet pack` as an additional source.

To smoke-test an installed tool, start a test server with native and RESP listeners and pass both endpoints to the smoke script.

```sh
dotnet run --file tools/ci/benchmark-smoke.cs -- squirix-bench tcp://localhost:5001 redis://localhost:6379
```
