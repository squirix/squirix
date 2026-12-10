using Squirix.Attributes;
using Squirix.Transport;

namespace Squirix.Networking.Scurry;

[Immutable]
internal readonly record struct BinaryClientReply(WireMessage? Response, SquirixTransportException? Failure);
