using System;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Cache;

/// <summary>Decides the visibility and renewal of a stored distributed value under the owner's write serialization.</summary>
internal static class RenewalAccess
{
    /// <summary>Reads the immutable policy of a live entry and computes its replacement deadline, if any.</summary>
    /// <typeparam name="T">The type used by the node to hold values.</typeparam>
    /// <param name="current">The entry observed in the serialized decision.</param>
    /// <param name="now">The owner clock at the decision point.</param>
    /// <returns>The payload when live, the new deadline when it changes, and whether a stored entry expired.</returns>
    /// <exception cref="DataLossException">The live entry has a malformed envelope or an unrepresentable deadline.</exception>
    internal static (ReadOnlyMemory<byte>? Payload, DateTime? RenewTo, bool Expired) Decide<T>(SlotEntry<T>? current, DateTime now) =>
        current == null ? default : Decide(current.Value, current.ExpiresUtc, now);

    /// <summary>Reads the policy of a live value and computes its replacement deadline, if any.</summary>
    /// <typeparam name="T">The type used by the node to hold values.</typeparam>
    /// <param name="value">The stored value observed in the serialized decision.</param>
    /// <param name="expiresUtc">The stored absolute deadline of the value.</param>
    /// <param name="now">The owner clock at the decision point.</param>
    /// <returns>The payload when live, the new deadline when it changes, and whether a stored entry expired.</returns>
    /// <exception cref="DataLossException">The live entry has a malformed envelope or an unrepresentable deadline.</exception>
    internal static (ReadOnlyMemory<byte>? Payload, DateTime? RenewTo, bool Expired) Decide<T>(T? value, DateTime? expiresUtc, DateTime now)
    {
        if (expiresUtc is { } expires && expires <= now)
            return (null, null, true);

        var payload = ReadPayload(value!, out var policy);
        if (policy.SlidingTicks == null)
            return (payload, null, false);

        if (expiresUtc == null || !policy.TryChooseDeadline(now, expiresUtc, out var deadline))
            throw new DataLossException("The distributed cache entry has an invalid sliding deadline.");
        var renewal = deadline > expiresUtc ? deadline : null;
        return (payload, renewal, false);
    }

    /// <summary>Reads the bytes and policy of an adapter entry without copying the payload.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="value">The stored value.</param>
    /// <param name="policy">The policy read from the envelope.</param>
    /// <returns>The payload, including a possible empty value.</returns>
    /// <exception cref="DataLossException">The entry is not a valid adapter envelope.</exception>
    internal static ReadOnlyMemory<byte> ReadPayload<T>(T value, out RenewalPolicy policy)
    {
        var bytes = value is SlotValue { Kind: SlotValueKind.Binary } binary ? binary.Memory : value as byte[];
        return RenewalPolicy.TryRead(bytes.Span, out policy)
            ? bytes[RenewalPolicy.HeaderLength..]
            : throw new DataLossException("The distributed cache entry has an invalid policy envelope.");
    }
}
