using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Range handoff frames carry the exact reservation, tuple bounds and term across transport.</summary>
public sealed class RangePeerFrameTests
{
    private static readonly RangeTransferIdentity Identity = new(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(),
        new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1),
        0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 3, 5, null, HandoffBoundary.FromKey("cache", "last"u8));
    private static readonly HandoffLogPosition Point = new(8, 3);
    private static readonly RangeTransferRecord Freeze = new(Identity, Point, RangeTransferStep.Freeze, Point, 0, ReplicaTargetStageDigest.Empty);

    /// <summary>A lost peer must release the spill without another request. A successful read renews the idle deadline.</summary>
    /// <param name="renew">Read one more part before abandoning the session.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AbandonedExportExpiresWithoutTraffic(bool renew, CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        using var sessions = new CatalogHandoffParticipant.ExportSessions(clock);
        var lease = CatalogHandoffParticipant.ExportSessions.IdleTimeout;
        var session = Guid.NewGuid();
        await using var spill = RangeParticipantStage.CreateSpill();
        spill.SetLength((2 * HandoffFields.ImageChunkBytes) + 1);
        string path = spill.Name;
        _ = await Assert.That((await ReadAsync(0)).HasValue).IsTrue();
        clock.Advance(lease / 2);
        if (renew)
            _ = await Assert.That((await ReadAsync(1)).HasValue).IsTrue();
        clock.Advance(lease / 2);
        _ = await Assert.That(spill.CanRead).IsEqualTo(renew);
        if (renew)
            clock.Advance(lease / 2);
        _ = await Assert.That(spill.CanRead).IsFalse();
        _ = await Assert.That(File.Exists(path)).IsFalse();
        _ = await Assert.That((await ReadAsync(renew ? 2 : 1)).HasValue).IsFalse();

        Task<(ReadOnlyMemory<byte> Bytes, long Length)?> ReadAsync(int part) =>
            sessions.ReadPartAsync("a", new RangePeerFrame
            {
                Action = RangePeerAction.Export, Group = Identity.Parent.Owner, Identity = Identity,
                Record = Freeze, Term = 4, Part = part, Session = session,
            }, 4, (_, _) => Task.FromResult<Stream>(spill), token);
    }

    /// <summary>A new term may take over one source spill, but must never duplicate it.</summary>
    [Test]
    public async Task ResumedExportReclaimsIdleReservation(CancellationToken token)
    {
        using var sessions = new CatalogHandoffParticipant.ExportSessions(new FakeTimeProvider());
        using var old = new MemoryStream(new byte[HandoffFields.ImageChunkBytes + 1]);
        var first = await sessions.ReadPartAsync("a", Request(4), 4, (_, _) => Task.FromResult<Stream>(old), token);
        _ = await Assert.That(first.HasValue).IsTrue();
        _ = await Assert.That(old.CanRead).IsTrue();
        var resumed = await sessions.ReadPartAsync("b", Request(5), 5, (_, _) =>
            old.CanRead ? throw new InvalidOperationException("The old export is still charged.") : Task.FromResult<Stream>(new MemoryStream()), token);
        _ = await Assert.That(resumed.HasValue).IsTrue();
        _ = await Assert.That(old.CanRead).IsFalse();

        static RangePeerFrame Request(ulong term) => new()
        {
            Action = RangePeerAction.Export, Group = Identity.Parent.Owner, Identity = Identity,
            Record = Freeze, Term = term, Part = 0, Session = Guid.NewGuid(),
        };
    }

    /// <summary>The speculative flag belongs only to a source freeze, never a final target append.</summary>
    [Test]
    public async Task WireDistinguishesPrecopyAndFinal()
    {
        byte[] bytes = [1, 2, 3];
        var chunk = new RangeTransferRecord(Identity, default, RangeTransferStep.Chunk, Point, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
        var final = RangePeerFrame.Parser.ParseFrom(Frame(false).ToByteArray());
        _ = await Assert.That(final.IsRequest()).IsTrue();
        _ = await Assert.That(final.Precopy).IsFalse();
        _ = await Assert.That(final.Record!.Digest).IsEqualTo(chunk.Digest);
        _ = await Assert.That(final.Record.Freeze).IsEqualTo(Point);
        _ = await Assert.That(final.Record.Chunk.Span.SequenceEqual(bytes)).IsTrue();
        _ = await Assert.That(Frame(true).IsRequest()).IsFalse();

        RangePeerFrame Frame(bool speculative) => new()
        {
            Action = RangePeerAction.Append, Identity = Identity, Group = Identity.Target, Term = 4, Record = chunk, Precopy = speculative,
        };
    }

    /// <summary>A proposal needs its exact elected term and cannot be decoded as a slot operation.</summary>
    [Test]
    public async Task AppendRequiresTermAndUnstampedPosition()
    {
        var command = Freeze with { Position = default, Freeze = default };
        var bytes = Frame(4, command).ToByteArray();
        var parsed = RangePeerFrame.Parser.ParseFrom(bytes);
        _ = await Assert.That(parsed.IsRequest()).IsTrue();
        _ = await Assert.That(parsed.Precopy).IsTrue();
        _ = await Assert.That(parsed.Identity).IsEqualTo(Identity);
        _ = await Assert.That(parsed.Record).IsEqualTo(command);
        _ = await Assert.That(Frame(0, command).IsRequest()).IsFalse();
        _ = await Assert.That(Frame(4, Freeze).IsRequest()).IsFalse();
        var foreign = bytes.AsSpan().ToArray();
        foreign[0]++;
        _ = await Assert.That(() => RangePeerFrame.Parser.ParseFrom(foreign)).Throws<InvalidDataException>();
        bytes[4]++;
        _ = await Assert.That(() => RangePeerFrame.Parser.ParseFrom(bytes)).Throws<InvalidDataException>();

        static RangePeerFrame Frame(ulong term, RangeTransferRecord record) => new()
        {
            Identity = Identity, Group = Identity.Parent.Owner, Term = term, Action = RangePeerAction.Append, Record = record, Precopy = true,
        };
    }

    /// <summary>AR34: the sender's explicit refusal is distinct from an empty image, and the relay checks its own limit.</summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RejectsOverBudgetSpool(bool refused, CancellationToken token)
    {
        _ = await Assert.That(async () =>
        {
            await using var unexpected = await CatalogHandoffPeerClient.ReceiveExportAsync(Freeze, 4, Send, token, maximumBytes: 1);
        }).Throws<RangeExportLimitException>();

        Task<RangePeerFrame?> Send(RangePeerFrame request, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var response = new RangePeerFrame
            {
                Action = refused ? RangePeerAction.ExportTooLarge : RangePeerAction.Export,
                Group = request.Group, Identity = request.Identity, Term = 4, Session = request.Session,
                Record = Freeze, Length = refused ? 0 : 2, Bytes = refused ? default : new byte[2],
            };
            return Task.FromResult<RangePeerFrame?>(RangePeerFrame.Parser.ParseFrom(response.ToByteArray()));
        }
    }

    /// <summary>Stage refusal is a reply, never a request to modify the target journal.</summary>
    [Test]
    public async Task StageRefusalCannotBeReplayedAsAnAppend()
    {
        var frame = new RangePeerFrame
        {
            Action = RangePeerAction.StageTooLarge, Group = Identity.Target, Identity = Identity, Term = 5,
        };
        var parsed = RangePeerFrame.Parser.ParseFrom(frame.ToByteArray());
        _ = await Assert.That(parsed.Action).IsEqualTo(RangePeerAction.StageTooLarge);
        _ = await Assert.That(parsed.IsRequest()).IsFalse();
    }

    /// <summary>No export may splice a later term, another session or a changed source barrier.</summary>
    /// <param name="failure">The injected reply mismatch or zero for a complete stream.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    public async Task ExportRequiresStableSession(int failure, CancellationToken token)
    {
        var payload = new byte[HandoffFields.ImageChunkBytes + 1];
        payload[0] = 15;
        payload[^1] = 75;
        var count = 0;
        var operation = CatalogHandoffPeerClient.ReceiveExportAsync(Freeze, 4, Send, token);
        if (failure == 0)
        {
            await using var result = await operation;
            _ = await Assert.That(result.Length).IsEqualTo((long)payload.Length);
            var contents = new byte[payload.Length];
            await result.ReadExactlyAsync(contents, token);
            _ = await Assert.That(contents.AsSpan().SequenceEqual(payload)).IsTrue();
        }
        else
        {
            _ = await Assert.That(async () =>
            {
                await using var unexpected = await operation;
            }).Throws<ServerCallException>();
        }

        _ = await Assert.That(count).IsEqualTo(2);

        Task<RangePeerFrame?> Send(RangePeerFrame request, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var parsed = RangePeerFrame.Parser.ParseFrom(request.ToByteArray());
            if (!parsed.IsRequest() || parsed.Part != count++)
                throw new InvalidDataException("Invalid range export request.");

            var fault = parsed.Part == 0 ? 0 : failure;
            var response = new RangePeerFrame
            {
                Action = RangePeerAction.Export, Group = parsed.Group, Identity = parsed.Identity,
                Term = fault == 1 ? 5UL : 4UL, Session = fault == 2 ? Guid.NewGuid() : parsed.Session,
                Record = fault == 3 ? Freeze with { Position = new(9, 3), Freeze = new(9, 3) } : Freeze,
                Length = fault == 4 ? payload.Length + 1 : payload.Length, Part = parsed.Part,
                Bytes = parsed.Part == 0 ? payload.AsMemory(0, HandoffFields.ImageChunkBytes) : payload.AsMemory(HandoffFields.ImageChunkBytes),
            };
            return Task.FromResult<RangePeerFrame?>(RangePeerFrame.Parser.ParseFrom(response.ToByteArray()));
        }
    }
}
