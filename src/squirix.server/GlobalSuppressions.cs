using System.Diagnostics.CodeAnalysis;

#pragma warning disable IDE0076 // Assembly-level targets use NDepend shorthand, not Roslyn documentation IDs.
[assembly:
    SuppressMessage(
        "NDepend",
        "ND2500:DontCreateThreadsExplicitly",
        Target = "Squirix.Server.Threading.DedicatedWorkerPool<T>.StartWorker()",
        Justification = "Isolate blocking disk writes from the runtime pool that drives timers and RPCs.")]
[assembly:
    SuppressMessage(
        "NDepend",
        "ND1803:TypesThatCouldBeDeclaredAsPrivateNestedInAParentType",
        Target = "Squirix.Server.Utils.NativeMethods",
        Justification = "A class that contains native P/Invoke declarations must be a static partial class, so it cannot be a private nested type.")]
#pragma warning restore IDE0076
