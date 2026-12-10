using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies the independently committed membership receipt of a new process.</summary>
internal static class DynamicAdmissionProbe
{
    internal static async Task JoinAsync(string directory, Guid clusterId, DynamicProcessNode applicant, DynamicProcessNode seed, int replicaCount, CancellationToken token)
    {
        var receipt = Path.Join(directory, applicant.NodeId, "cluster-join-receipt");
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(token);
        var started = StartCandidateAsync();
        try
        {
            await (Started: started, Receipt: receipt).WaitUntilAsync(
                static state => File.Exists(state.Receipt) || state.Started.IsCompleted,
                TimeSpan.FromSeconds(25),
                TimeProvider.System,
                token);
            await VerifyReceiptAsync(receipt, clusterId, applicant.NodeId, token);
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

        async Task StartCandidateAsync()
        {
            await using var admitted = await applicant.JoinAsync(directory, clusterId, seed, replicaCount, stopping.Token);
        }
    }

    private static async Task VerifyReceiptAsync(string path, Guid clusterId, string nodeId, CancellationToken token)
    {
        await using var stream = File.OpenRead(path);
        using var receipt = await JsonDocument.ParseAsync(stream, cancellationToken: token);
        var root = receipt.RootElement;
        var admission = root.GetProperty("Admission");
        _ = await Assert.That(root.GetProperty("Manifest").GetProperty("ClusterId").GetGuid()).IsEqualTo(clusterId);
        _ = await Assert.That(admission.GetProperty("Node").GetProperty(nameof(DynamicProcessNode.NodeId)).GetString()).IsEqualTo(nodeId);
        _ = await Assert.That(admission.GetProperty("OperationId").GetGuid()).IsNotEqualTo(Guid.Empty);
        _ = await Assert.That(admission.GetProperty("Revision").GetUInt64()).IsGreaterThan(0UL);
    }
}
