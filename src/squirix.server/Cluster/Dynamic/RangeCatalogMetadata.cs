using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json.Serialization;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

internal readonly record struct RangeCatalogPolicy(int Version, ulong Revision, bool ObserveOnly, bool Paused, int Low, int High, int Concurrency)
{
    internal const int MaximumObservedRanges = 4096;

    [JsonRequired]
    public RangePlacementExecution Execution { get; init; }

    internal bool ValidSettings => Version == 1 && Low > 0 && High < 10000 && Low < High &&
        Concurrency is >= 1 and <= 4;
}

internal readonly record struct RangeCatalogOverlay(
    Guid Parent, ulong Epoch, Guid Source, Guid Target, Guid Plan, Guid Attempt, ulong SourceConfig, ulong TargetConfig,
    ulong Decision, ulong Freeze, ulong Ready, ulong Activation, string Digest, string Namespace, string Key);

internal readonly record struct RangeCatalogGrant(Guid Group, long Available, long Used);

internal readonly record struct RangeCatalogReservation(Guid Operation, Guid Source, Guid Target, ulong DebitIndex, long Amount);

internal readonly record struct RangeCatalogTerminal(RangeCatalogReservation Reservation, bool Refunded, ulong AppliedIndex, ulong Revision);

internal readonly record struct RangeCatalogCapacity(
    string Namespace, long Limit, ImmutableArray<RangeCatalogGrant> Grants, ImmutableArray<RangeCatalogReservation> Reservations,
    ImmutableArray<RangeCatalogTerminal> Terminals);

internal sealed record RangeCatalogMetadata(
    RangeCatalogPolicy Policy,
    ImmutableArray<Guid> Retired,
    ImmutableArray<RangeCatalogOverlay> Overlays,
    ImmutableArray<RangeCatalogCapacity> Capacity)
{
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RangePlacementBudget? Budget { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RangeNamespaceQuota? NamespaceQuota { get; init; }

    [JsonRequired]
    public ImmutableArray<RangeGroupLifecycle> Lifecycle { get; init; } = [];

    [JsonRequired]
    public ImmutableArray<RangeDecision> Decisions { get; init; } = [];

    [JsonRequired]
    public ImmutableArray<RangeGrantDecision> GrantDecisions { get; init; } = [];

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RangeExpansion? Expansion { get; init; }

    [JsonRequired]
    public RangePlacementQueue Placement { get; init; } = new();

    internal void Validate(CatalogCheckpoint checkpoint, Dictionary<Guid, RangeRoute> active)
    {
        Budget?.Validate();
        Placement.Validate(checkpoint, Policy);
        Expansion?.Validate(checkpoint);
        NamespaceQuota?.Validate();
        if (!Policy.ValidSettings || Policy.Revision == 0 || Policy.Revision > checkpoint.Revision ||
            Retired.IsDefault || Overlays.IsDefault || Capacity.IsDefault)
            throw new InvalidDataException("Invalid range catalog policy or missing metadata.");

        var retired = new HashSet<Guid>();
        foreach (var id in Retired)
        {
            if (id == Guid.Empty || active.ContainsKey(id) || !retired.Add(id))
                throw new InvalidDataException("Invalid retired range identity.");
        }

        var attempts = new HashSet<Guid>();
        var prefixes = new Dictionary<Guid, RangeCatalogOverlay>();
        foreach (var overlay in Overlays)
        {
            if (!active.TryGetValue(overlay.Parent, out var route) || route.Owner != overlay.Source || route.Epoch != overlay.Epoch ||
                overlay.Source == overlay.Target || overlay.Plan == Guid.Empty || overlay.Attempt == Guid.Empty || !attempts.Add(overlay.Attempt) ||
                overlay.SourceConfig == 0 || overlay.TargetConfig == 0 || overlay.Decision == 0 || overlay.Decision > checkpoint.Revision ||
                overlay.Activation <= overlay.Ready || overlay.Ready == 0 || overlay.Freeze == 0 ||
                overlay.Digest is not { Length: 64 } || overlay.Digest.AsSpan().ContainsAnyExcept("0123456789abcdef".AsSpan()) ||
                string.IsNullOrEmpty(overlay.Namespace))
                throw new InvalidDataException("Invalid activated range overlay.");

            RangeCatalogState.RequireReady(checkpoint, overlay.Target, overlay.Decision);
            try
            {
                var hash = RangePartitioner.Hash(overlay.Key);
                if (hash < route.Start || hash >= route.End)
                    throw new InvalidDataException("Activated prefix lies outside its parent.");

                if (prefixes.TryGetValue(overlay.Parent, out var previous) &&
                    (previous.Target != overlay.Target || previous.Plan != overlay.Plan || previous.Decision >= overlay.Decision ||
                     previous.Activation >= overlay.Activation || previous.Freeze >= overlay.Freeze ||
                     RangeTupleComparer.Compare(RangePartitioner.Hash(previous.Key), System.Text.Encoding.UTF8.GetBytes(previous.Namespace),
                         System.Text.Encoding.UTF8.GetBytes(previous.Key), hash, System.Text.Encoding.UTF8.GetBytes(overlay.Namespace),
                         System.Text.Encoding.UTF8.GetBytes(overlay.Key)) >= 0))
                    throw new InvalidDataException("Incompatible or regressing ownership prefixes.");

                prefixes[overlay.Parent] = overlay;
            }
            catch (ArgumentException error)
            {
                throw new InvalidDataException("Malformed overlay cursor.", error);
            }
        }

        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var capacity in Capacity)
        {
            if (string.IsNullOrEmpty(capacity.Namespace) || !names.Add(capacity.Namespace) || capacity.Limit <= 0 ||
                capacity.Grants.IsDefault || capacity.Reservations.IsDefault || capacity.Terminals.IsDefault)
                throw new InvalidDataException("Invalid capacity scope.");

            var groups = new HashSet<Guid>();
            Int128 total = 0;
            foreach (var grant in capacity.Grants)
            {
                RangeCatalogState.RequireReady(checkpoint, grant.Group, checkpoint.Revision);
                if (grant.Available < 0 || grant.Used < 0 || !groups.Add(grant.Group))
                    throw new InvalidDataException("Invalid group grant.");

                total += (Int128)grant.Available + grant.Used;
            }

            foreach (var reservation in capacity.Reservations)
            {
                if (reservation.Operation == Guid.Empty || !attempts.Add(reservation.Operation) || reservation.Amount <= 0 ||
                    reservation.Source == reservation.Target || reservation.DebitIndex == 0 ||
                    !groups.Contains(reservation.Source) || !groups.Contains(reservation.Target))
                    throw new InvalidDataException("Invalid in-flight grant.");

                total += reservation.Amount;
            }

            foreach (var terminal in capacity.Terminals)
            {
                var operation = terminal.Reservation;
                if (operation.Operation == Guid.Empty || !attempts.Add(operation.Operation) || operation.Amount <= 0 ||
                    operation.Amount > capacity.Limit || operation.Source == operation.Target || operation.DebitIndex == 0 ||
                    operation.Source == Guid.Empty || operation.Target == Guid.Empty || terminal.AppliedIndex == 0 ||
                    (terminal.Refunded && terminal.AppliedIndex <= operation.DebitIndex) ||
                    terminal.Revision == 0 || terminal.Revision > checkpoint.Revision)
                    throw new InvalidDataException("Invalid terminal grant proof.");
            }

            if (total != capacity.Limit)
                throw new InvalidDataException("Grant accounting does not conserve capacity.");
        }
    }
}

[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(RangeCatalogMetadata), TypeInfoPropertyName = "Metadata")]
internal sealed partial class RangeCatalogJsonContext : JsonSerializerContext;
