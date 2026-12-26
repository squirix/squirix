using System;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Persistence.Replication.EarlierGroupMemberState;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>How the member state and the bootstrap offer are encoded in a metadata record, and how a record of an earlier version is told from damage.</summary>
[Immutable]
public sealed class GroupMemberStateCodecTests : ServerUnitTestBase
{
    /// <summary>Offset of the member state byte in an encoded record: magic(4) + version(1) + four ulongs.</summary>
    private const int StateOffset = 5 + 32;

    private static readonly GroupMemberState[] States = [GroupMemberState.Unseeded, GroupMemberState.Complete, GroupMemberState.Incomplete];

    /// <summary>Every state with either offer value is read back as written.</summary>
    /// <returns>A task that completes when the assertions are done.</returns>
    [Test]
    public async Task StateAndOfferRoundTrip()
    {
        // Each state is tried with both offer values: even steps are not offered, odd steps are.
        for (var step = 0; step < States.Length * 2; step++)
        {
            var state = States[step / 2];
            var offered = step % 2 == 1;
            var meta = Meta(state, offered);
            var buffer = Encode(in meta);

            var decoded = GroupLogCodec.TryDecodeMeta(buffer, out var read);

            _ = await Assert.That(decoded).IsTrue();
            _ = await Assert.That((read.MemberState, read.BootstrapOffered, read.CurrentTerm, read.VotedFor)).IsEqualTo((state, offered, 4UL, "node-b"));
        }
    }

    /// <summary>The record grew by the two bytes of the state and the offer against the earlier layout.</summary>
    /// <returns>A task that completes when the assertions are done.</returns>
    [Test]
    public async Task EncodedSizeGrewByTwoBytes()
    {
        var meta = new GroupLogMetadata(GroupId, ReadOnlyMemory<byte>.Empty, 0UL, 4UL, string.Empty, 0UL, 0UL, GroupMemberState.Complete, false);
        var earlier = EncodeEarlier(GroupId, 4UL);

        _ = await Assert.That(GroupLogCodec.ComputeMetaEncodedLength(in meta)).IsEqualTo(earlier.Length + 2);
    }

    /// <summary>A state byte outside the named values makes the record invalid.</summary>
    /// <returns>A task that completes when the assertions are done.</returns>
    [Test]
    public async Task UnknownStateByteIsInvalid()
    {
        var buffer = Encode(Meta(GroupMemberState.Complete, false));
        buffer[StateOffset] = 3;
        Reseal(buffer);

        _ = await Assert.That(GroupLogCodec.TryDecodeMeta(buffer, out _)).IsFalse();
    }

    /// <summary>An offer byte other than zero or one makes the record invalid.</summary>
    /// <returns>A task that completes when the assertions are done.</returns>
    [Test]
    public async Task UnknownOfferByteIsInvalid()
    {
        var buffer = Encode(Meta(GroupMemberState.Unseeded, true));
        buffer[StateOffset + 1] = 2;
        Reseal(buffer);

        _ = await Assert.That(GroupLogCodec.TryDecodeMeta(buffer, out _)).IsFalse();
    }

    /// <summary>A well-framed slot holding an earlier metadata version is unsupported.</summary>
    /// <returns>A task that completes when the assertions are done.</returns>
    [Test]
    public async Task EarlierVersionSlotIsUnsupported()
    {
        var image = EarlierImage();

        var read = GroupMetadataSlots.Select(image);

        _ = await Assert.That(read.Status).IsEqualTo(GroupMetadataReadStatus.Unsupported);
    }

    /// <summary>A damaged slot stays corrupt, whether it held the current version or an earlier one.</summary>
    /// <returns>A task that completes when the assertions are done.</returns>
    [Test]
    public async Task DamagedSlotStaysCorrupt()
    {
        var earlier = EarlierImage();
        earlier[40]++;
        var current = new byte[GroupMetadataSlots.FileSize];
        var meta = Meta(GroupMemberState.Complete, false);
        GroupMetadataSlots.Encode(current.AsSpan(0, GroupMetadataSlots.SlotSize), 1UL, in meta);
        current[40]++;

        _ = await Assert.That(GroupMetadataSlots.Select(earlier).Status).IsEqualTo(GroupMetadataReadStatus.Corrupt);
        _ = await Assert.That(GroupMetadataSlots.Select(current).Status).IsEqualTo(GroupMetadataReadStatus.Corrupt);
    }

    private static byte[] Encode(in GroupLogMetadata meta)
    {
        var buffer = new byte[GroupLogCodec.ComputeMetaEncodedLength(in meta)];
        GroupLogCodec.EncodeMeta(in meta, buffer);
        return buffer;
    }

    private static GroupLogMetadata Meta(GroupMemberState state, bool offered) =>
        new(GroupId, new byte[] { 1, 2, 3 }, 2UL, 4UL, "node-b", 7UL, 5UL, state, offered);
}
