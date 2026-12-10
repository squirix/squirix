using System;

namespace Squirix.Networking.Scurry;

internal interface IWireParser
{
    WireMessage ParseFrom(ReadOnlySpan<byte> bytes);
}
