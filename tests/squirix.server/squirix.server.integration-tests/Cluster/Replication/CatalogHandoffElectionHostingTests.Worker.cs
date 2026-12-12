using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Recovers two in-flight slots with a single worker permit and a stalled activation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(90_000)]
    public Task ParallelWorkersSurviveLeaderChanges(CancellationToken token) =>
        ParallelSlots.VerifyAsync(5, false, false, ParallelSchedule.Worker, token);

    private sealed partial class ParallelSlots
    {
        private sealed class WorkerRecovery
        {
            private readonly ParallelSlots _scenario;
            private readonly TaskCompletionSource _refused = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource<string> _resumed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _waiting = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly int _held;
            private string? _former;
            private bool _allowSibling;

            internal WorkerRecovery(ParallelSlots scenario, int held)
            {
                _scenario = scenario;
                _held = held;
            }

            internal async Task RunAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster, Authority metadata, CursorHandoff.PendingBatch first, CursorHandoff.PendingBatch second, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                // Seed the two durable attempts. From restart onward only the hosted worker can advance either slot.
                await _scenario.DecideAsync(metadata, first, model, keys, token);
                var (hosts, control) = cluster;
                foreach (var (app, _) in hosts)
                    await app.DisposeAsync();
                control.EnableWorker(_held, Attach);
                await control.StartAllAsync(token);
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var intent = second.Intent;
                var groups = (Source: intent.Source.ToString("N"), Target: intent.Target.ToString("N"));
                await _refused.Task.WaitAsync(TimeSpan.FromSeconds(15), metadata.Committer.Clock, token);
                await (catalog, intent.Slot).WaitUntilAsync(
                    static state => CatalogTransferLedger.Find(state.catalog.Current!.Transfers, state.Slot)?.Batch?.Decision != null,
                    TimeSpan.FromSeconds(10),
                    TimeProvider.System,
                    token);
                _ = await Assert.That(model.Decide(intent.Slot, intent.ClaimIndex, intent.AttemptIndex)).IsTrue();
                await _scenario.EvidenceAsync(metadata, "worker-both-decided", keys, model, token);
                Volatile.Write(ref _allowSibling, true);
                await PublishedAsync(metadata, second, model, keys, token);
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await VerifyActiveAsync(pair, keys[1], intent.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, intent.Epoch + 1, Values(keys[1], "target-ack"), keys[1].History, token);
                await CursorWire.VerifyFencedAsync(pair, intent.Epoch, ProbeKeys(keys[0]), keys[0].History, token);
                await CursorWire.WriteAsync(pair.Source, intent.Epoch, Values(keys[2], "control-ack"), keys[2].History, token);
                Volatile.Write(ref _former, catalog.LocalNodeId);
                await _waiting.Task.WaitAsync(TimeSpan.FromSeconds(10), metadata.Committer.Clock, token);
                metadata = await _scenario.ReplaceAsync(hosts, control, metadata, token);
                var successor = await _resumed.Task.WaitAsync(TimeSpan.FromSeconds(10), metadata.Committer.Clock, token);
                _ = await Assert.That(successor).IsEqualTo(metadata.App.Services.Require<CatalogHostState>().LocalNodeId);
                await _scenario.EvidenceAsync(metadata, "worker-resumed", keys, model, token);
                pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await CursorWire.VerifyFencedAsync(pair, intent.Epoch, ProbeKeys(keys[0]), keys[0].History, token);
                await VerifyActiveAsync(pair, keys[1], intent.Epoch, "target-ack", token);
                _release.SetResult();
                await PublishedAsync(metadata, first, model, keys, token);
                await VerifyActiveAsync(pair, keys[0], intent.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, intent.Epoch + 1, Values(keys[0], "target-ack"), keys[0].History, token);
                var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
                await _scenario.ColdRestartAsync(cluster, revision, groups, keys, model, intent.Epoch, token);
            }

            private async Task PublishedAsync(Authority metadata, CursorHandoff.PendingBatch pending, SlotRangeTrace model, Keys[] keys, CancellationToken token)
            {
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var intent = pending.Intent;
                await (catalog, intent.Slot).WaitUntilAsync(
                    static state => CatalogTransferLedger.Find(state.catalog.Current!.Transfers, state.Slot) == null,
                    TimeSpan.FromSeconds(15),
                    TimeProvider.System,
                    token);
                _ = await Assert.That(model.Publish(intent.Slot, intent.ClaimIndex, intent.AttemptIndex, catalog.Current!.Revision, true)).IsTrue();
                await _scenario.EvidenceAsync(metadata, "worker-published", keys, model, token);
            }

            private void Attach(TestServiceCollection services)
            {
                var index = services.FindIndex(static entry => entry.ServiceType == typeof(IHandoffPeerHandler));
                var registration = services[index];
                var factory = registration.ImplementationFactory!;
                services[index] = registration with
                {
                    ImplementationFactory = provider =>
                    {
                        if (factory(provider) is not IHandoffPeerHandler inner)
                            throw new InvalidOperationException("Missing handoff participant.");

                        var local = provider.Require<CatalogHostState>().LocalNodeId;
                        return new Barrier(this, inner, local);
                    },
                };
            }

            private sealed record Barrier(WorkerRecovery Gate, IHandoffPeerHandler Inner, string Local) : IHandoffPeerHandler
            {
                public async Task<HandoffPeerReceipt?> ExecuteAsync(string peer, HandoffPeerRequest request, CancellationToken cancellationToken)
                {
                    if (request.Step != HandoffPeerStep.Activate)
                        return await Inner.ExecuteAsync(peer, request, cancellationToken);

                    if (request.Intent.Slot != Gate._held)
                        return Volatile.Read(ref Gate._allowSibling) ? await Inner.ExecuteAsync(peer, request, cancellationToken) : null;

                    var former = Volatile.Read(ref Gate._former);
                    if (former == null)
                    {
                        _ = Gate._refused.TrySetResult();
                    }
                    else if (!string.Equals(former, peer, StringComparison.Ordinal))
                    {
                        _ = Gate._resumed.TrySetResult(peer);
                    }
                    else if (string.Equals(Local, peer, StringComparison.Ordinal))
                    {
                        _ = Gate._waiting.TrySetResult();
                        await Gate._release.Task.WaitAsync(cancellationToken);
                    }

                    return Gate._release.Task.IsCompleted ? await Inner.ExecuteAsync(peer, request, cancellationToken) : null;
                }
            }
        }
    }
}
