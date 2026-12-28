using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.Net.Security;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Utils;

namespace Squirix.Server.ClusterRuntime.Transport;

/// <summary>Frames one small admission exchange on a dedicated authenticated protocol.</summary>
internal static class CatalogJoinWire
{
    private const int MaximumReplyBytes = 24 * 1024 * 1024;
    private const int MaximumRequestBytes = 32 * 1024;

    internal static SslApplicationProtocol Protocol { get; } = new("squirix-catalog-join-v1");

    internal static Task<CatalogJoinReply> ReadReplyAsync(Stream stream, CancellationToken token) =>
        ReadAsync(stream, CatalogJoinJsonContext.Default.Reply, MaximumReplyBytes, token);

    internal static Task<CatalogJoinRequest> ReadRequestAsync(Stream stream, CancellationToken token) =>
        ReadAsync(stream, CatalogJoinJsonContext.Default.Request, MaximumRequestBytes, token);

    internal static Task WriteReplyAsync(Stream stream, CatalogJoinReply reply, CancellationToken token) =>
        WriteAsync(stream, reply, CatalogJoinJsonContext.Default.Reply, MaximumReplyBytes, token);

    internal static Task WriteRequestAsync(Stream stream, CatalogJoinRequest request, CancellationToken token) => WriteAsync(
        stream,
        request,
        CatalogJoinJsonContext.Default.Request,
        MaximumRequestBytes,
        token);

    private static async Task<T> ReadAsync<T>(Stream stream, JsonTypeInfo<T> format, int maximumBytes, CancellationToken token)
        where T : class
    {
        using var owner = MemoryPool<byte>.Shared.Rent(sizeof(int));
        var header = owner.Memory[..sizeof(int)];
        await stream.ReadExactlyAsync(header, token).ConfigureAwait(false);
        var length = BinaryPrimitives.ReadInt32LittleEndian(header.Span);
        if (length <= 0 || length > maximumBytes)
            throw new InvalidDataException("Catalog admission message length is invalid.");

        var bytes = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            await stream.ReadExactlyAsync(bytes.AsMemory(0, length), token).ConfigureAwait(false);
            var decoded = JsonSerializer.Deserialize(bytes.AsSpan(0, length), format);
            return decoded ?? ThrowHelper.Throw<T>(new InvalidDataException("Catalog admission message is empty."));
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException("Catalog admission message is malformed.", exception);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(bytes, true);
        }
    }

    private static async Task WriteAsync<T>(Stream stream, T value, JsonTypeInfo<T> format, int maximumBytes, CancellationToken token)
    {
        var data = JsonSerializer.SerializeToUtf8Bytes(value, format);
        if (data.Length > maximumBytes)
            throw new InvalidDataException("Catalog admission message length is invalid.");

        using var owner = MemoryPool<byte>.Shared.Rent(sizeof(int));
        var header = owner.Memory[..sizeof(int)];
        BinaryPrimitives.WriteInt32LittleEndian(header.Span, data.Length);
        await stream.WriteAsync(header, token).ConfigureAwait(false);
        await stream.WriteAsync(data, token).ConfigureAwait(false);
    }
}
