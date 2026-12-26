using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Range handoff frames carry the exact reservation, tuple bounds and term across transport.</summary>
public sealed class RangePeerFrameTests
{
    private static readonly RangeTransferIdentity Identity = new(
        Guid.NewGuid(),
        Guid.NewGuid(),
        Guid.NewGuid(),
        new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1),
        0,
        RangeBoundaryCodec.EndOfSpace,
        Guid.NewGuid(),
        3,
        5,
        null,
        HandoffBoundary.FromKey("cache", "last"u8));

    private static readonly HandoffLogPosition Point = new(8, 3);
    private static readonly RangeTransferRecord Freeze = new(Identity, Point, RangeTransferStep.Freeze, Point, 0, ReplicaTargetStageDigest.Empty);

    /// <summary>A lost peer must release the spill without another request. A successful read renews the idle deadline.</summary>
    /// <param name="renew">Read one more part before abandoning the session.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The spill is not backed by a file.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AbandonedExportExpiresWithoutTraffic(bool renew, CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        using var sessions = new CatalogHandoffParticipant.ExportSessions(clock);
        await using var spill = RangeParticipantStage.CreateSpill();
        await CheckExpirationAsync(spill, sessions, clock, renew, token);
    }

    /// <summary>A new term may take over one source spill, but must never duplicate it.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ResumedExportReclaimsIdleReservation(CancellationToken token)
    {
        using var sessions = new CatalogHandoffParticipant.ExportSessions(new FakeTimeProvider());
        await using var old = new MemoryStream(new byte[HandoffFields.ImageChunkBytes + 1]);
        var first = await sessions.ReadPartAsync("a", Request(4), 4, (_, _) => Task.FromResult<Stream>(old), token);
        _ = await Assert.That(first != null).IsTrue();
        _ = await Assert.That(old.CanRead).IsTrue();
        var resumed = await sessions.ReadPartAsync(
            "b",
            Request(5),
            5,
            (_, _) =>
                old.CanRead ? throw new InvalidOperationException("The old export is still charged.") : Task.FromResult<Stream>(new MemoryStream()),
            token);
        _ = await Assert.That(resumed != null).IsTrue();
        _ = await Assert.That(old.CanRead).IsFalse();
        return;

        static RangePeerFrame Request(ulong term)
        {
            return new RangePeerFrame
            {
                Action = RangePeerAction.Export,
                Group = Identity.Parent.Owner,
                Identity = Identity,
                Record = Freeze,
                Term = term,
                Part = 0,
                Session = Guid.NewGuid(),
            };
        }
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
        return;

        RangePeerFrame Frame(bool speculative)
        {
            return new RangePeerFrame
            {
                Action = RangePeerAction.Append,
                Identity = Identity,
                Group = Identity.Target,
                Term = 4,
                Record = chunk,
                Precopy = speculative,
            };
        }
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
        byte[] foreign = [.. bytes];
        foreign[0]++;
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(foreign, static input => _ = RangePeerFrame.Parser.ParseFrom(input));
        bytes[4]++;
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RangePeerFrame.Parser.ParseFrom(input));
        return;

        static RangePeerFrame Frame(ulong term, RangeTransferRecord record)
        {
            return new RangePeerFrame
            {
                Identity = Identity,
                Group = Identity.Parent.Owner,
                Term = term,
                Action = RangePeerAction.Append,
                Record = record,
                Precopy = true,
            };
        }
    }

    /// <summary>AR34: the sender's explicit refusal is distinct from an empty image, and the relay checks its own limit.</summary>
    /// <param name="refused">Whether the source refuses the export.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RejectsOverBudgetSpool(bool refused, CancellationToken token)
    {
        var export = CatalogHandoffPeerClient.ReceiveExportAsync(Freeze, 4, SendAsync, token, 1);
        _ = await NodeAsyncAssert.ThrowsAsync<RangeExportLimitException>(DisposeExportAsync(export), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        return;

        Task<RangePeerFrame?> SendAsync(RangePeerFrame request, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var response = new RangePeerFrame
            {
                Action = refused ? RangePeerAction.ExportTooLarge : RangePeerAction.Export,
                Group = request.Group,
                Identity = request.Identity,
                Term = 4,
                Session = request.Session,
                Record = Freeze,
                Length = refused ? 0 : 2,
                Bytes = refused ? default : new byte[2],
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
            Action = RangePeerAction.StageTooLarge,
            Group = Identity.Target,
            Identity = Identity,
            Term = 5,
        };
        var parsed = RangePeerFrame.Parser.ParseFrom(frame.ToByteArray());
        _ = await Assert.That(parsed.Action).IsEqualTo(RangePeerAction.StageTooLarge);
        _ = await Assert.That(parsed.IsRequest()).IsFalse();
    }

    /// <summary>No export may splice a later term, another session or a changed source barrier.</summary>
    /// <param name="failure">The injected reply mismatch or zero for a complete stream.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidDataException">The export request is malformed or out of sequence.</exception>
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
        var operation = CatalogHandoffPeerClient.ReceiveExportAsync(Freeze, 4, SendAsync, token);
        if (failure == 0)
        {
            await using var result = await operation;
            _ = await Assert.That(result.Length).IsEqualTo(payload.LongLength);
            var contents = new byte[payload.Length];
            await result.ReadExactlyAsync(contents, token);
            _ = await Assert.That(contents.AsSpan().SequenceEqual(payload)).IsTrue();
        }
        else
        {
            _ = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(DisposeExportAsync(operation), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        }

        _ = await Assert.That(count).IsEqualTo(2);
        return;

        Task<RangePeerFrame?> SendAsync(RangePeerFrame request, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var parsed = RangePeerFrame.Parser.ParseFrom(request.ToByteArray());
            if (!parsed.IsRequest() || parsed.Part != count++)
                throw new InvalidDataException("Invalid range export request.");

            var fault = parsed.Part == 0 ? 0 : failure;
            return RespondAsync(parsed, payload, fault);
        }
    }

    private static async Task CheckExpirationAsync(
        Stream spill,
        CatalogHandoffParticipant.ExportSessions sessions,
        FakeTimeProvider clock,
        bool renew,
        CancellationToken token)
    {
        var lease = CatalogHandoffParticipant.ExportSessions.IdleTimeout;
        var session = Guid.NewGuid();
        var opened = Task.FromResult(spill);
        spill.SetLength((2 * HandoffFields.ImageChunkBytes) + 1);
        var path = spill is RangeSpillStream scratch ? scratch.Name : throw new InvalidOperationException("Expected a file-backed spill.");
        _ = await Assert.That((await ReadAsync(0)) != null).IsTrue();
        clock.Advance(lease / 2);
        if (renew)
            _ = await Assert.That((await ReadAsync(1)) != null).IsTrue();
        clock.Advance(lease / 2);
        _ = await Assert.That(spill.CanRead).IsEqualTo(renew);
        if (renew)
            clock.Advance(lease / 2);
        _ = await Assert.That(spill.CanRead).IsFalse();
        _ = await Assert.That(File.Exists(path)).IsFalse();
        _ = await Assert.That((await ReadAsync(renew ? 2 : 1)) != null).IsFalse();
        return;

        Task<(ReadOnlyMemory<byte> Bytes, long Length)?> ReadAsync(int part)
        {
            return sessions.ReadPartAsync(
                "a",
                new RangePeerFrame
                {
                    Action = RangePeerAction.Export,
                    Group = Identity.Parent.Owner,
                    Identity = Identity,
                    Record = Freeze,
                    Term = 4,
                    Part = part,
                    Session = session,
                },
                4,
                (_, _) => opened,
                token);
        }
    }

    private static async Task DisposeExportAsync(Task<Stream> operation)
    {
        await using var unexpected = await operation;
    }

    private static Task<RangePeerFrame?> RespondAsync(RangePeerFrame parsed, byte[] payload, int fault)
    {
        var response = new RangePeerFrame
        {
            Action = RangePeerAction.Export,
            Group = parsed.Group,
            Identity = parsed.Identity,
            Term = fault == 1 ? 5UL : 4UL,
            Session = fault == 2 ? Guid.NewGuid() : parsed.Session,
            Record = fault == 3 ? Freeze with { Position = new HandoffLogPosition(9, 3), Freeze = new HandoffLogPosition(9, 3) } : Freeze,
            Length = fault == 4 ? payload.Length + 1 : payload.Length,
            Part = parsed.Part,
            Bytes = parsed.Part == 0 ? payload.AsMemory(0, HandoffFields.ImageChunkBytes) : payload.AsMemory(HandoffFields.ImageChunkBytes),
        };
        return Task.FromResult<RangePeerFrame?>(RangePeerFrame.Parser.ParseFrom(response.ToByteArray()));
    }
}
