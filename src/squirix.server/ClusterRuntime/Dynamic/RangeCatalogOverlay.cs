using System;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal readonly record struct RangeCatalogOverlay(
    Guid Parent,
    ulong Epoch,
    Guid Source,
    Guid Target,
    Guid Plan,
    Guid Attempt,
    ulong SourceConfig,
    ulong TargetConfig,
    ulong Decision,
    ulong Freeze,
    ulong Ready,
    ulong Activation,
    string Digest,
    string Namespace,
    string Key);
