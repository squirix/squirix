using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.ChaosTests.Cluster;

/// <summary>Verifies the independently committed membership receipt of a new process.</summary>
internal static class DynamicAdmissionProbe
{
    internal static async Task JoinAsync(string directory, Guid clusterId, DynamicProcessNode applicant, DynamicProcessNode seed, int replicaCount, CancellationToken token)
    {
        var receipt = Path.Join(directory, applicant.NodeId, "range-data", "cluster-join-receipt");
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(token);
        var started = StartCandidateAsync();
        try
        {
            await (Started: started, Receipt: receipt).WaitUntilAsync(
                static state => File.Exists(state.Receipt) || state.Started.IsCompleted,
                TimeSpan.FromSeconds(25),
                TimeProvider.System,
                token);
            await VerifyReceiptAsync(directory, clusterId, applicant.NodeId, replicaCount, token);
        }
        finally
        {
            await stopping.CancelAsync();
            try
            {
                await started;
            }
            catch (OperationCanceledException) when (!token.IsCancellationRequested && stopping.IsCancellationRequested)
            {
                // A new data replica can wait for its data quorum after metadata publishes the durable receipt.
            }
        }

        return;

        async Task StartCandidateAsync()
        {
            await using var admitted = await applicant.JoinAsync(directory, clusterId, seed, replicaCount, stopping.Token);
        }
    }

    internal static async Task VerifyReceiptAsync(string directory, Guid clusterId, string nodeId, int replicaCount, CancellationToken token)
    {
        var volume = Path.Join(directory, nodeId, "range-data");
        await using var pending = File.OpenRead(Path.Join(volume, "cluster-join-request"));
        using var request = await JsonDocument.ParseAsync(pending, cancellationToken: token);
        var attempt = request.RootElement;
        _ = await Assert.That(attempt.GetProperty("ClusterId").GetGuid()).IsEqualTo(clusterId);
        _ = await Assert.That(attempt.GetProperty("ProtocolVersion").GetInt32()).IsEqualTo(2);
        _ = await Assert.That(attempt.GetProperty("ExpectedReplicaCount").GetInt32()).IsEqualTo(replicaCount);
        await using var stream = File.OpenRead(Path.Join(volume, "cluster-join-receipt"));
        using var receipt = await JsonDocument.ParseAsync(stream, cancellationToken: token);
        var root = receipt.RootElement;
        var admission = root.GetProperty("Admission");
        _ = await Assert.That(root.GetProperty("Manifest").GetProperty("Version").GetInt32()).IsEqualTo(2);
        _ = await Assert.That(root.GetProperty("Manifest").GetProperty("ClusterId").GetGuid()).IsEqualTo(clusterId);
        _ = await Assert.That(JsonElement.DeepEquals(attempt.GetProperty("Node"), admission.GetProperty("Node"))).IsTrue();
        _ = await Assert.That(admission.GetProperty("Node").GetProperty(nameof(DynamicProcessNode.NodeId)).GetString()).IsEqualTo(nodeId);
        _ = await Assert.That(admission.GetProperty("OperationId").GetGuid()).IsNotEqualTo(Guid.Empty);
        _ = await Assert.That(admission.GetProperty("OperationId").GetGuid()).IsEqualTo(attempt.GetProperty("OperationId").GetGuid());
        _ = await Assert.That(admission.GetProperty("Revision").GetUInt64()).IsGreaterThan(0UL);
    }
}
