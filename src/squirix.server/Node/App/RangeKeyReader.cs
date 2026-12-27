using System;
using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

/// <summary>Reads the ordered physical inventory, including expired entries awaiting replicated removal.</summary>
/// <param name="start">The inclusive lower hash bound.</param>
/// <param name="end">The exclusive upper hash bound.</param>
/// <param name="token">Cancels the traversal.</param>
/// <returns>Physical keys ordered by hash, namespace and key.</returns>
internal delegate IAsyncEnumerable<CacheKey> RangeKeyReader(ulong start, UInt128 end, CancellationToken token);
