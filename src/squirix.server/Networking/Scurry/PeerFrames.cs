using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.Net.Security;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Core;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Scurry;

/// <summary>Correlated peer RPC frames over mutually authenticated TLS.</summary>
internal static class PeerFrames
{
    internal const int MaxInFlight = 8;
    internal const int ReplyBytes = 16;
    internal const int RequestBytes = 28;
    internal static readonly TimeSpan IdleTimeout = RpcAttemptTimeout.PerAttempt;
    internal static readonly SslApplicationProtocol Protocol = new("squirix-peer/3");
    internal static readonly UTF8Encoding Text = new(false, true);
    private const int BinaryTraceParentFlag = 1 << 28;
    private const int DigestFingerprintFlag = 1 << 27;
    private const uint Magic = 0x53515033;
    private const int SizeMask = 0x00ff_ffff;
    private static readonly SearchValues<char> UppercaseHex = SearchValues.Create("0123456789ABCDEF");

    internal static (byte[] Bytes, bool IsDigest) EncodeFingerprint(string? fingerprint)
    {
        if (string.IsNullOrEmpty(fingerprint))
            return ([], false);

        return fingerprint.Length == RingFingerprint.DigestBytes * 2 && !fingerprint.AsSpan().ContainsAnyExcept(UppercaseHex)
            ? (Convert.FromHexString(fingerprint), true)
            : (Text.GetBytes(fingerprint), false);
    }

    internal static (int Status, int Size) ReadReply(ReadOnlySpan<byte> header)
    {
        var word = ReadPackedWord(header);
        var status = word >>> 24;
        var size = word & SizeMask;
        return status > 16 || (size > EntryLimits.MaxReceiveMessageSizeBytes && size != Frames.ExtendedSize)
            ? throw new InvalidDataException("Invalid peer response status or length.")
            : (status, size);
    }

    internal static long ReadReplyId(ReadOnlySpan<byte> header) => ReadId(header[8..]);

    internal static Request ReadRequest(ReadOnlySpan<byte> header)
    {
        var body = ReadPackedWord(header);
        var metadata = BinaryPrimitives.ReadInt32BigEndian(header[16..]);
        var request = new Request(
            body & SizeMask,
            BinaryPrimitives.ReadInt64BigEndian(header[8..]),
            Unsafe.BitCast<byte, PeerOperation>(byte.CreateTruncating(body >>> 24)),
            (metadata >>> 19) & 0xff,
            (metadata >>> 10) & 0x1ff,
            metadata & 0x3ff,
            (metadata & DigestFingerprintFlag) != 0,
            (metadata & BinaryTraceParentFlag) != 0,
            ReadId(header[20..]));
        var invalid = (request.Body > EntryLimits.MaxReceiveMessageSizeBytes && request.Body != Frames.ExtendedSize) || !HasValidMetadata(in request, metadata) ||
                      request.Budget is < -1 or 0 || request.Budget > (uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond;
        return invalid ? throw new InvalidDataException("Invalid peer frame dimensions or deadline.") : request;
    }

    internal static void WriteReply(Span<byte> header, int status, int length, long id = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(id);
        BinaryPrimitives.WriteInt64BigEndian(header[8..], id);
        ArgumentOutOfRangeException.ThrowIfNegative(status);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(status, 16);
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (length != Frames.ExtendedSize)
            ArgumentOutOfRangeException.ThrowIfGreaterThan(length, EntryLimits.MaxSendMessageSizeBytes);
        BinaryPrimitives.WriteUInt64BigEndian(header, (ulong.CreateChecked(Magic) << 32) | uint.CreateTruncating((status << 24) | length));
    }

    internal static void WriteRequest(Span<byte> header, in Request request)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.Id);
        BinaryPrimitives.WriteInt64BigEndian(header[20..], request.Id);
        if (!HasValidSendBody(request.Body) || request.Fingerprint < 0 || request.Parent < 0 || request.State < 0 || !HasValidMetadata(in request, 0))
            throw new ArgumentOutOfRangeException(nameof(request));

        var operation = uint.CreateChecked(Unsafe.BitCast<PeerOperation, byte>(request.Operation));
        var body = (operation << 24) | uint.CreateChecked(request.Body);
        var flags = (request.FingerprintIsDigest ? DigestFingerprintFlag : 0) | (request.TraceParentIsBinary ? BinaryTraceParentFlag : 0);
        var metadata = flags | (request.Fingerprint << 19) | (request.Parent << 10) | request.State;
        BinaryPrimitives.WriteUInt64BigEndian(header, (ulong.CreateChecked(Magic) << 32) | body);
        BinaryPrimitives.WriteInt64BigEndian(header[8..], request.Budget);
        BinaryPrimitives.WriteInt32BigEndian(header[16..], metadata);
    }

    private static bool HasValidMetadata(in Request request, int metadata) =>
        (metadata >>> 29) == 0 &&
        request is { Fingerprint: <= 128, Parent: <= Frames.MaxTraceParentLength, State: <= Frames.MaxTraceStateLength } &&
        (!request.TraceParentIsBinary || request.Parent == WireTraceParent.ByteCount) &&
        (!request.FingerprintIsDigest || request.Fingerprint == RingFingerprint.DigestBytes);

    private static bool HasValidSendBody(int size) => size is >= 0 and <= EntryLimits.MaxSendMessageSizeBytes || size == Frames.ExtendedSize;

    private static long ReadId(ReadOnlySpan<byte> bytes)
    {
        var id = BinaryPrimitives.ReadInt64BigEndian(bytes);
        return id > 0 ? id : throw new InvalidDataException("Invalid peer correlation identifier.");
    }

    private static int ReadPackedWord(ReadOnlySpan<byte> header)
    {
        var word = BinaryPrimitives.ReadUInt64BigEndian(header);
        return word >> 32 == Magic ? int.CreateTruncating(word) : throw new InvalidDataException("Unsupported Squirix peer protocol version.");
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Request(
        int Body,
        long Budget,
        PeerOperation Operation,
        int Fingerprint,
        int Parent,
        int State,
        bool FingerprintIsDigest = false,
        bool TraceParentIsBinary = false,
        long Id = 1)
    {
        internal int Metadata => Fingerprint + Parent + State;
    }
}
