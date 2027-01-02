using System;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Replica operation fingerprints hash the serialized request, whatever its size, exactly as if the serialized bytes were hashed in one piece.</summary>
[Immutable]
public sealed class ReplicaOperationFingerprintsTests : ServerUnitTestBase
{
    private const string CacheName = "cache";
    private const string Key = "key";
    private const string OperationId = "0123456789abcdef0123456789abcdef";

    /// <summary>Every mutation preserves the UTF-8 field order, including long and non-ASCII fields.</summary>
    /// <param name="keyLength">The key length around the stack buffer boundary.</param>
    [Test]
    [Arguments(0)]
    [Arguments(100)]
    [Arguments(500)]
    [Arguments(4096)]
    [Arguments((IncrementalHashBufferWriter.ChunkBytes / 2) - 1)]
    public async Task AllKindsKeepCanonicalFields(int keyLength)
    {
        const string operationId = "операция-😀";
        const string cacheName = "кэш-😀";
        var key = new string('я', keyLength) + "😀\uD800";
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("значение-😀"), 17);
        var expiration = TimeSpan.FromTicks(123456789);
        var touchPayload = GC.AllocateUninitializedArray<byte>(sizeof(long));
        BinaryPrimitives.WriteInt64LittleEndian(touchPayload, expiration.Ticks);
        var expiredPayload = GC.AllocateUninitializedArray<byte>(sizeof(long) * 2);
        BinaryPrimitives.WriteInt64LittleEndian(expiredPayload, entry.Version);
        BinaryPrimitives.WriteInt64LittleEndian(expiredPayload.AsSpan(sizeof(long)), 987654321L);

        await SequenceAssert.EqualAsync(
            Oracle(ReplicaMutationKinds.Set, entry.MapToWire().ToByteArray(), operationId, cacheName, key),
            ReplicaOperationFingerprints.Set(operationId, cacheName, key, entry));
        await SequenceAssert.EqualAsync(
            Oracle(ReplicaMutationKinds.TryAdd, entry.MapToWire().ToByteArray(), operationId, cacheName, key),
            ReplicaOperationFingerprints.AddIfAbsent(operationId, cacheName, key, entry));
        await SequenceAssert.EqualAsync(
            Oracle(ReplicaMutationKinds.Update, ServerWireMapping.CacheValueToWire<StoredValue>(default).ToByteArray(), operationId, cacheName, key),
            ReplicaOperationFingerprints.Update(operationId, cacheName, key, default));
        await SequenceAssert.EqualAsync(Oracle(ReplicaMutationKinds.Remove, [], operationId, cacheName, key), ReplicaOperationFingerprints.Remove(operationId, cacheName, key));
        await SequenceAssert.EqualAsync(
            Oracle(ReplicaMutationKinds.RemoveExpiration, [], operationId, cacheName, key),
            ReplicaOperationFingerprints.RemoveExpiration(operationId, cacheName, key));
        await SequenceAssert.EqualAsync(
            Oracle(ReplicaMutationKinds.Touch, touchPayload, operationId, cacheName, key),
            ReplicaOperationFingerprints.Touch(operationId, cacheName, key, expiration));
        await SequenceAssert.EqualAsync(
            Oracle(ReplicaMutationKinds.Expire, expiredPayload, string.Empty, cacheName, key),
            ReplicaOperationFingerprints.Expire(cacheName, key, entry.Version, 987654321L));
    }

    /// <summary>Binary values hash like the owning wire encoder, including entry deadlines.</summary>
    /// <param name="length">The number of binary payload bytes.</param>
    /// <param name="slice">Whether unrelated bytes precede the value in its backing array.</param>
    [Test]
    [Arguments(0, false)]
    [Arguments(5, false)]
    [Arguments(IncrementalHashBufferWriter.ChunkBytes + 1, false)]
    [Arguments(IncrementalHashBufferWriter.ChunkBytes + 1, true)]
    public async Task BinaryFingerprintsMatchSerializedBytes(int length, bool slice)
    {
        var value = BinaryValue(length, slice);
        var entry = new NodeCacheEntry<StoredValue>(value, expiresUtc: DateTime.UnixEpoch.AddDays(1), expiration: TimeSpan.FromMinutes(1));
        var entryBytes = entry.MapToWire().ToByteArray();
        var valueBytes = ServerWireMapping.CacheValueToWire(value).ToByteArray();
        await SequenceAssert.EqualAsync(Oracle(ReplicaMutationKinds.Set, entryBytes), ReplicaOperationFingerprints.Set(OperationId, CacheName, Key, entry));
        await SequenceAssert.EqualAsync(Oracle(ReplicaMutationKinds.TryAdd, entryBytes), ReplicaOperationFingerprints.AddIfAbsent(OperationId, CacheName, Key, entry));
        await SequenceAssert.EqualAsync(Oracle("replace-entry", entryBytes), ReplicaOperationFingerprints.ReplaceEntry(OperationId, CacheName, Key, entry));
        await SequenceAssert.EqualAsync(Oracle(ReplicaMutationKinds.Update, valueBytes), ReplicaOperationFingerprints.Update(OperationId, CacheName, Key, in value));
    }

    /// <summary>Conditional replacements preserve the original mutation-v2 fingerprints across encoder changes.</summary>
    /// <param name="length">The number of binary payload bytes.</param>
    /// <param name="slice">Whether to skip the first byte of the backing array.</param>
    /// <param name="index">The expected replica log index.</param>
    /// <param name="expected">The fixed fingerprint of the original request.</param>
    [Test]
    [Arguments(0, false, 7UL, "3C028CF9C0311CDBD844D3A7D67D16593187076482A2D0CE0EB15D0E9F350CA9")]
    [Arguments(5, false, 7UL, "F8BB730B68F4740CED38BC0C3DA0942775B7CD4D1D55F9BD4C50BF1DB64F63F6")]
    [Arguments(5, false, 8UL, "58C70F9B071DF3B0FA55F13541C21AC8A804154D51F5037950AB51FF9DF2C1F5")]
    [Arguments(16_385, false, 7UL, "F78EB9EC987072F033C9507D8698D03AFAA2457357EFA73B5A4954EEA4E983B3")]
    [Arguments(16_385, true, 7UL, "F024B742DF6D25255C6DADBC916DEC7E47FC4613DBB1A600268A3409772AFD9D")]
    public async Task ConditionalReplacementKeepsFingerprint(int length, bool slice, ulong index, string expected)
    {
        var origin = new ReplicaEntryOrigin(new Guid(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), index);
        var entry = new NodeCacheEntry<StoredValue>(BinaryValue(length, slice)) { ExpectedVersion = new ReplicaEntryVersion(origin) };
        var actual = ReplicaOperationFingerprints.ReplaceEntry(OperationId, CacheName, Key, entry);

        _ = await Assert.That(Convert.ToHexString(actual)).IsEqualTo(expected);
    }

    /// <summary>String mutations hash the same wire bytes around the stack and chunk boundaries.</summary>
    /// <param name="valueLength">The length of the string value.</param>
    [Test]
    [Arguments(0)]
    [Arguments(100)]
    [Arguments(500)]
    [Arguments(520)]
    [Arguments(IncrementalHashBufferWriter.ChunkBytes)]
    [Arguments(IncrementalHashBufferWriter.ChunkBytes + 100)]
    [Arguments(200_000)]
    public async Task EntryFingerprintsMatchSerializedBytes(int valueLength)
    {
        var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText(new string('x', valueLength)), Version = 1, Expiration = TimeSpan.FromMinutes(1) };
        var bytes = entry.MapToWire().ToByteArray();

        var set = ReplicaOperationFingerprints.Set(OperationId, CacheName, Key, entry);
        var add = ReplicaOperationFingerprints.AddIfAbsent(OperationId, CacheName, Key, entry);

        await SequenceAssert.EqualAsync(Oracle(ReplicaMutationKinds.Set, bytes), set);
        await SequenceAssert.EqualAsync(Oracle(ReplicaMutationKinds.TryAdd, bytes), add);
        await SequenceAssert.EqualAsync(
            Oracle(ReplicaMutationKinds.Update, ServerWireMapping.CacheValueToWire(entry.Value).ToByteArray()),
            ReplicaOperationFingerprints.Update(OperationId, CacheName, Key, entry.Value));
    }

    /// <summary>The same request has the same fingerprint, and another value has another.</summary>
    [Test]
    public async Task FingerprintTellsRequestsApart()
    {
        var first = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("a"), Version = 1 };
        var second = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("b"), Version = 1 };

        await SequenceAssert.EqualAsync(ReplicaOperationFingerprints.Set(OperationId, CacheName, Key, first), ReplicaOperationFingerprints.Set(OperationId, CacheName, Key, first));
        _ = await Assert.That(Convert.ToHexString(ReplicaOperationFingerprints.Set(OperationId, CacheName, Key, first)))
                        .IsNotEqualTo(Convert.ToHexString(ReplicaOperationFingerprints.Set(OperationId, CacheName, Key, second)));
    }

    /// <summary>An update hashes the same bytes as the serialized value, for a scalar and for a JSON value of any size.</summary>
    /// <param name="jsonLength">The number of array items of the JSON value; zero means a scalar.</param>
    [Test]
    [Arguments(0)]
    [Arguments(10)]
    [Arguments(10_000)]
    public Task UpdateFingerprintMatchesSerializedBytes(int jsonLength)
    {
        var value = jsonLength == 0 ? StoredValue.FromInteger(42L) : StoredValue.FromJson(JsonValueKit.Create(ArrayOfOnes(jsonLength)).Bytes);
        var bytes = ServerWireMapping.CacheValueToWire(value).ToByteArray();

        var fingerprint = ReplicaOperationFingerprints.Update(OperationId, CacheName, Key, in value);

        return SequenceAssert.EqualAsync(Oracle(ReplicaMutationKinds.Update, bytes), fingerprint);
    }

    private static void AppendField(IncrementalHash hash, string field)
    {
        var bytes = Encoding.UTF8.GetBytes(field);
        Span<byte> length = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32LittleEndian(length, bytes.Length);
        hash.AppendData(length);
        hash.AppendData(bytes);
    }

    private static string ArrayOfOnes(int count)
    {
        var builder = new StringBuilder("[");
        for (var i = 0; i < count; i++)
            _ = builder.Append("1,");

        return builder.Append("0]").ToString();
    }

    private static StoredValue BinaryValue(int length, bool slice)
    {
        var buffer = new byte[slice ? length + 1 : length];
        for (var i = 0; i < buffer.Length; i++)
            buffer[i] = byte.CreateTruncating(i + 1);

        return slice ? StoredValue.FromPayloadSuffix(StoredValueKind.Binary, buffer, 1) : StoredValue.FromBinary(buffer);
    }

    private static byte[] Oracle(string kind, byte[] payload, string operationId = OperationId, string cacheName = CacheName, string key = Key)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendField(hash, "squirix-mutation-v2");
        AppendField(hash, operationId);
        AppendField(hash, cacheName);
        AppendField(hash, key);
        AppendField(hash, kind);
        hash.AppendData(payload);
        return hash.GetHashAndReset();
    }
}
