using System;
using System.Runtime.InteropServices;

namespace Squirix.Internal;

/// <summary>One invocation of the SDK write transport, including any pre-submission failure.</summary>
/// <param name="Cache">Cache namespace.</param>
/// <param name="Key">Cache key.</param>
/// <param name="Operation">Logical operation identity.</param>
/// <param name="Endpoint">Transport authority.</param>
/// <param name="Group">Routing group.</param>
/// <param name="Term">Leader term.</param>
/// <param name="Epoch">Range epoch.</param>
/// <param name="Asking">Whether the request asks a transfer target.</param>
/// <param name="Start">Start timestamp.</param>
/// <param name="End">Completion timestamp.</param>
/// <param name="Failure">Transport failure, if any.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct SetAttempt(
    string Cache,
    string Key,
    string Operation,
    string Endpoint,
    string? Group,
    ulong? Term,
    ulong? Epoch,
    bool Asking,
    long Start,
    long End,
    Exception? Failure);
