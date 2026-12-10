# HybridCache with Squirix as L2

Start a Squirix server using the [server guide](https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/server-mode.md).
The sample connects to `tcp://localhost:5001` by default. Set `Squirix__Endpoint` to use another node or an HTTPS endpoint for TLS.
If the server requires JWT authentication, set `SQUIRIX_SAMPLE_BEARER_TOKEN` for the sample processes.

From the repository root, write a value, then read the same key from a new process.

```shell
dotnet run --project samples/hybrid-cache -- set demo
dotnet run --project samples/hybrid-cache -- get demo
```

The first process creates a value containing its process ID. The second prints the same ID because it retrieves the value
from Squirix rather than calling the factory.

See the [provider guide](https://squirix.io/docs/distributed-cache/) for installation, expiration and L1 behavior.
