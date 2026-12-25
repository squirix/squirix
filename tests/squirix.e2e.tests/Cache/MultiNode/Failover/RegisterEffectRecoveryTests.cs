using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using Effect = Squirix.Server.TestKit.Hosting.RegisterEffectAudit.Effect;

namespace Squirix.E2ETests.Cache.MultiNode.Failover;

/// <summary>Cold recovery may extend a checkpoint but must preserve every acknowledged effect.</summary>
public sealed class RegisterEffectRecoveryTests
{
    /// <summary>Each group can have an acknowledged final write beyond its on-disk checkpoint.</summary>
    /// <param name="replicas">Number of groups and voters in the process fixture.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task RecoveredPrefixMustCoverEveryAck(int replicas)
    {
        var checkpoint = new List<Effect>();
        var recovered = new List<Effect>();
        var expected = new RegisterWrite[2 * replicas];
        for (var i = 0; i < replicas; i++)
        {
            var first = new Effect($"group-{i}", 7, 2, $"first-{i}", $"key-{i}", 1, "0100000000");
            var last = first with { Index = 8, Operation = $"last-{i}", Value = 2 };
            checkpoint.Add(first);
            recovered.Add(first);
            recovered.Add(last);
            expected[2 * i] = Write(in first);
            expected[(2 * i) + 1] = Write(in last);
        }

        var missing = NodeExceptionAssert.For<InvalidDataException>().Throws(expected, checkpoint, RegisterEffects.Verify);
        _ = await Assert.That(missing.Message).Contains("Missing committed register effect");
        recovered.Reverse();
        RegisterEffects.VerifyCheckpoint(checkpoint, recovered);
        RegisterEffects.Verify(expected, recovered);
        recovered.RemoveAt(0);
        var lost = NodeExceptionAssert.For<InvalidDataException>().Throws(expected, recovered, RegisterEffects.Verify);
        _ = await Assert.That(lost.Message).Contains($"last-{replicas - 1}");
    }

    /// <summary>Neither replacing a committed frame nor including an unrelated tail may pass.</summary>
    [Test]
    public async Task RejectsChangedCheckpointAndUnknownTail()
    {
        var effect = new Effect("group", 7, 2, "first", "key", 1, "0100000000");
        List<Effect> checkpoint = [effect];
        List<Effect> changed = [effect with { Term = 3 }];
        var invalid = NodeExceptionAssert.For<InvalidDataException>().Throws(checkpoint, changed, RegisterEffects.VerifyCheckpoint);
        _ = await Assert.That(invalid.Message).Contains("Changed committed register prefix");
        List<Effect> extra = [effect, effect with { Index = 8, Operation = "unknown" }];
        RegisterWrite[] writes = [Write(in effect)];
        var unknown = NodeExceptionAssert.For<InvalidDataException>().Throws(writes, extra, RegisterEffects.Verify);
        _ = await Assert.That(unknown.Message).Contains("Unexpected or repeated register effect");
    }

    private static RegisterWrite Write(in Effect effect) =>
        new(effect.Key, effect.Value, 1, 2, true) { Stamp = new RegisterStamp(Guid.Empty, effect.Operation, 1, 2, false) };
}
