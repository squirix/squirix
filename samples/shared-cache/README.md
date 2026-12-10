# Share a cache between processes

Start a Squirix server using the [server guide](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/server-mode.md).
The sample connects to `tcp://localhost:5001` by default. Set `Squirix__Endpoint` to use another node or an HTTPS endpoint for TLS.
If the server requires JWT authentication, set `SQUIRIX_SAMPLE_BEARER_TOKEN` for the sample processes.

From the repository root, write a typed banner in one process and read it back in another.

```shell
dotnet run --project samples/shared-cache -- put welcome "Hello from the first process"
dotnet run --project samples/shared-cache -- get welcome
```

The second process prints `Hello from the first process`. Reading an unwritten key reports a miss and exits with code 1.
