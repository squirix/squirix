using System;
using System.Buffers;
using System.Buffers.Text;
using System.IO;
using System.Text;
using Squirix.Core;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Codec;

namespace Squirix.Internal;

/// <summary>Identifies a position in one namespace and one committed cluster routing revision.</summary>
/// <param name="Cluster">Durable cluster identifier.</param>
/// <param name="Revision">Committed catalog revision.</param>
/// <param name="CacheName">The canonical cache namespace.</param>
/// <param name="Group">Position in the ordered groups.</param>
/// <param name="AfterKey">Exclusive lower key boundary in the selected group.</param>
internal readonly record struct NativeScanCursor(Guid Cluster, ulong Revision, string CacheName, int Group, string AfterKey)
{
    private const byte Version = 1;
    private const int MaximumTokenBytes = 4096;

    internal static NativeScanCursor Parse(string cursor)
    {
        if (cursor.Length == 0 || cursor.Length > Base64Url.GetEncodedLength(MaximumTokenBytes))
            throw Invalid(nameof(cursor));

        var bytes = ArrayPool<byte>.Shared.Rent(Base64Url.GetMaxDecodedLength(cursor.Length));
        try
        {
            if (!Base64Url.TryDecodeFromChars(cursor, bytes, out var written))
                throw Invalid(nameof(cursor));

            var reader = new WireReader(bytes.AsSpan(0, written));
            if (reader.Byte() != Version || !Guid.TryParseExact(reader.Text(), "N", out var cluster) || cluster == Guid.Empty)
                throw Invalid(nameof(cursor));

            var revision = reader.Unsigned();
            var cacheName = CacheNameOf(reader.Text());
            var group = int.CreateChecked(reader.Unsigned());
            var after = reader.Text();
            if (after.Length != 0)
                KeyInputValidator.Validate(after, nameof(cursor));

            return revision != 0 && group < RedisHashSlot.Count && reader.Remaining == 0
                ? new NativeScanCursor(cluster, revision, cacheName, group, after)
                : throw Invalid(nameof(cursor));
        }
        catch (Exception error) when (error is InvalidDataException or DecoderFallbackException or OverflowException)
        {
            throw Invalid(nameof(cursor));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(bytes);
        }
    }

    internal string Encode()
    {
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(Version);
        writer.Text(Cluster.ToString("N"));
        writer.Unsigned(Revision);
        writer.Text(CacheName);
        writer.Unsigned(ulong.CreateChecked(Group));
        writer.Text(AfterKey);
        return Base64Url.EncodeToString(buffer.WrittenSpan);
    }

    private static string CacheNameOf(string value) => Core.CacheName.ParsePublic(value, "cursor").Canonical;

    private static ArgumentException Invalid(string parameter) => new("Invalid cluster scan cursor.", parameter);
}
