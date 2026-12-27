using System;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies the stored distributed expiration policy and the owner's initial upsert decision.</summary>
public sealed class DistributedCachePolicyTests : ServerUnitTestBase
{
    /// <summary>Changing both reader and writer must not silently break persisted v1 envelopes.</summary>
    [Test]
    public async Task EnvelopeMatchesPersistedV1()
    {
        byte[] persisted =
        [
            0x53, 0x51, 0x44, 0x43, 1, 3,
            1, 0, 0, 0, 0, 0, 0, 0,
            2, 0, 0, 0, 0, 0, 0, 0,
            42,
        ];
        var policy = new DistributedCachePolicy(1, 2);
        await SequenceAssert.EqualAsync(persisted, policy.Encode([42]));
        _ = await Assert.That(DistributedCachePolicy.TryRead(persisted, out var decoded)).IsTrue();
        _ = await Assert.That(decoded).IsEqualTo(policy);
    }

    /// <summary>An access at the inclusive deadline records expiry even if its sliding interval could extend it.</summary>
    [Test]
    public async Task AccessAtDeadlineDecidesExpiry()
    {
        var deadline = DateTime.UnixEpoch.AddSeconds(1);
        var policy = new DistributedCachePolicy(null, TimeSpan.FromSeconds(10).Ticks);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(policy.Encode([1])), expiresUtc: deadline);
        var decision = ReplicaMutationDecisions.DecideDistributedAccess(entry, deadline, out var payload);
        _ = await Assert.That(decision.Entry).IsNull();
        _ = await Assert.That(payload).IsNull();
        _ = await Assert.That(decision.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
    }

    /// <summary>A result-only access distinguishes a present empty value from a missing key.</summary>
    [Test]
    public async Task EmptyAccessRemainsPresent()
    {
        var policy = new DistributedCachePolicy(null, null);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(policy.Encode([])));
        var present = ReplicaMutationDecisions.DecideDistributedAccess(entry, DateTime.UnixEpoch, out var payload);
        var missing = ReplicaMutationDecisions.DecideDistributedAccess(null, DateTime.UnixEpoch, out var missingPayload);
        _ = await Assert.That(present.Entry).IsNull();
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(missing.Outcome)).IsFalse();
        var decodedPayload = await Assert.That(payload).IsNotNull();
        _ = await Assert.That(decodedPayload.Length).IsEqualTo(0);
        _ = await Assert.That(missingPayload).IsNull();
    }

    /// <summary>An explicit Unix epoch cap and empty payload have an unambiguous representation.</summary>
    [Test]
    public async Task EmptyPayloadKeepsExplicitEpochCap()
    {
        var policy = new DistributedCachePolicy(0, null);
        var encoded = policy.Encode([]);
        byte[] golden = [0x53, 0x51, 0x44, 0x43, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        _ = await Assert.That(encoded.AsSpan().SequenceEqual(golden)).IsTrue();
        _ = await Assert.That(DistributedCachePolicy.TryRead(encoded, out var decoded)).IsTrue();
        _ = await Assert.That(decoded).IsEqualTo(policy);
    }

    /// <summary>Future or internally inconsistent headers cannot be used as renewal policies.</summary>
    [Test]
    public async Task MalformedPolicyHeaderIsRejected()
    {
        var encoded = new DistributedCachePolicy(1, null).Encode([]);
        _ = await Assert.That(DistributedCachePolicy.TryRead(encoded.AsSpan(0, 21), out _)).IsFalse();
        encoded[4] = 2;
        _ = await Assert.That(DistributedCachePolicy.TryRead(encoded, out _)).IsFalse();
        encoded[4] = 1;
        encoded[5] = 4;
        _ = await Assert.That(DistributedCachePolicy.TryRead(encoded, out _)).IsFalse();
        encoded[5] = 0;
        _ = await Assert.That(DistributedCachePolicy.TryRead(encoded, out _)).IsFalse();
        encoded[5] = 3;
        _ = await Assert.That(DistributedCachePolicy.TryRead(encoded, out _)).IsFalse();
    }

    /// <summary>Checks that compact receipt proves refresh but cannot prove get bytes.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ReceiptProvesRefreshOnly()
    {
        var id = Guid.NewGuid().ToString("N");
        var get = new ReplicaDistributedAccessRequest(id, "cache", "key", false);
        var refresh = new ReplicaDistributedAccessRequest(id, "cache", "key", true);
        get.Replay(ReplicaOutcomeCodec.Applied);
        refresh.Replay(ReplicaOutcomeCodec.Applied);
        _ = await Assert.That(get.ReplayBeforePrepare).IsTrue();
        _ = await Assert.That(get.IsCompleted).IsTrue();
        var failure = await Assert.That(get.Failure).IsTypeOf<SquirixException>();
        _ = await Assert.That(failure?.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
        _ = await Assert.That(get.Payload).IsNull();
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(refresh.OutcomeOrThrow())).IsTrue();
    }

    /// <summary>A renewal cannot shorten the current deadline or cross its cap.</summary>
    [Test]
    public async Task RenewalFloorsAndClampsDeadline()
    {
        var policy = new DistributedCachePolicy(4, 16_000);
        var epoch = DateTime.UnixEpoch;
        _ = await Assert.That(policy.TryChooseDeadline(epoch.AddTicks(1000), null, out var initial)).IsTrue();
        _ = await Assert.That(initial).IsEqualTo(epoch.AddMilliseconds(1));
        _ = await Assert.That(policy.TryChooseDeadline(epoch, epoch.AddMilliseconds(3), out var kept)).IsTrue();
        _ = await Assert.That(kept).IsEqualTo(epoch.AddMilliseconds(3));
        _ = await Assert.That(policy.TryChooseDeadline(epoch.AddMilliseconds(3), kept, out var clamped)).IsTrue();
        _ = await Assert.That(clamped).IsEqualTo(epoch.AddMilliseconds(4));
        _ = await Assert.That(policy.TryChooseDeadline(DateTime.MaxValue, null, out _)).IsFalse();
    }

    /// <summary>A dedicated frame can become an envelope once without changing replay identity.</summary>
    [Test]
    public async Task OwnedTailPreservesFingerprint()
    {
        const int prefix = 40;
        var body = new byte[512];
        body.AsSpan().Fill(255);
        var policy = new DistributedCachePolicy(null, 50_000);
        var copy = new DistributedCacheWrite(in policy, body.AsSpan(prefix), 25_000);
        var owned = new DistributedCacheWrite(in policy, body.AsSpan(prefix), 25_000, body);
        _ = await Assert.That(owned.Envelope.Memory.Equals(body.AsMemory(prefix - DistributedCachePolicy.HeaderLength))).IsTrue();
        await SequenceAssert.EqualAsync(copy.Envelope.Bytes, owned.Envelope.Bytes);

        var expected = ReplicaOperationFingerprints.Set("op", "cache", "key", new NodeCacheEntry<StoredValue>(copy.Envelope, copy));
        var prepared = owned.Materialize<StoredValue>(DateTime.UnixEpoch);
        var actual = ReplicaOperationFingerprints.Set("op", "cache", "key", new NodeCacheEntry<StoredValue>(owned.Envelope, owned));
        await SequenceAssert.EqualAsync(expected, actual);
        await SequenceAssert.EqualAsync(copy.Materialize<StoredValue>(DateTime.UnixEpoch).Value.Bytes, prepared.Value.Bytes);
    }

    /// <summary>Borrowed, foreign, short and non-tail buffers must remain untouched.</summary>
    [Test]
    public async Task OnlyDedicatedTailCanBeReused()
    {
        var policy = new DistributedCachePolicy(null, null);
        var body = new byte[512];
        var foreign = new byte[512];
        var borrowed = new DistributedCacheWrite(in policy, body.AsSpan(40));
        var unrelated = new DistributedCacheWrite(in policy, foreign.AsSpan(40), ownedBody: body);
        var middle = new DistributedCacheWrite(in policy, body.AsSpan(39, 472), ownedBody: body);
        var shortPrefix = new DistributedCacheWrite(in policy, body.AsSpan(1), ownedBody: body);
        await SequenceAssert.EqualAsync(new byte[512], body);
        body.AsSpan().Fill(255);
        foreign.AsSpan().Fill(255);
        await SequenceAssert.EqualAsync(policy.Encode(new byte[472]), borrowed.Envelope.Bytes);
        await SequenceAssert.EqualAsync(borrowed.Envelope.Bytes, unrelated.Envelope.Bytes);
        await SequenceAssert.EqualAsync(borrowed.Envelope.Bytes, middle.Envelope.Bytes);
        await SequenceAssert.EqualAsync(policy.Encode(new byte[511]), shortPrefix.Envelope.Bytes);
    }

    /// <summary>The prepare step carries owned bytes and the exact chosen deadline together.</summary>
    [Test]
    public async Task SetPinsDeadlineAndOwnsPayload()
    {
        var now = DateTime.UnixEpoch.AddTicks(1000);
        var policy = new DistributedCachePolicy(2, 50_000);
        byte[] source = [0, 255, 128];
        var write = new DistributedCacheWrite(in policy, source);
        var decision = ReplicaMutationDecisions.DecideSet(new NodeCacheEntry<StoredValue>(write.Envelope, write), now);
        source[1] = 0;
        var prepared = decision.Entry!;
        var bytes = JournalEntryPayload.EncodeOwned(in prepared);
        _ = await Assert.That(JournalEntryPayload.TryDecode<StoredValue>(bytes, out var entry, out _)).IsTrue();
        var stored = StoredValueProbe.Binary(entry!.Value);
        _ = await Assert.That(DistributedCachePolicy.TryRead(stored, out var decoded)).IsTrue();
        _ = await Assert.That(decoded).IsEqualTo(policy);
        _ = await Assert.That(stored.AsSpan(22).SequenceEqual(new byte[] { 0, 255, 128 })).IsTrue();
        var expectedDeadline = DateTime.UnixEpoch.AddMilliseconds(2);
        _ = await Assert.That(decision.ExpiresUtcTicks).IsEqualTo(expectedDeadline.Ticks);
        _ = await Assert.That(entry.ExpiresUtc).IsNull();
        _ = await Assert.That(entry.Expiration).IsNull();
    }
}
