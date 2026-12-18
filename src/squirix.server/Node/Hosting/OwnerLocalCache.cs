using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Hosting;

internal sealed record OwnerLocalCache(IRequestCache<StoredValue> Value);
