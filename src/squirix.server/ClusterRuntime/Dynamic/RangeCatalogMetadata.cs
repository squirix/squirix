using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text;
using System.Text.Json.Serialization;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record RangeCatalogMetadata(
    RangeCatalogPolicy Policy,
    ImmutableArray<Guid> Retired,
    ImmutableArray<RangeCatalogOverlay> Overlays,
    ImmutableArray<RangeCatalogCapacity> Capacity)
{
    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal RangePlacementBudget? Budget { get; init; }

    [JsonInclude]
    [JsonRequired]
    internal ImmutableArray<RangeDecision> Decisions { get; init; } = [];

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal RangeExpansion? Expansion { get; init; }

    [JsonInclude]
    [JsonRequired]
    internal ImmutableArray<RangeGrantDecision> GrantDecisions { get; init; } = [];

    [JsonInclude]
    [JsonRequired]
    internal ImmutableArray<RangeGroupLifecycle> Lifecycle { get; init; } = [];

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal RangeNamespaceQuota? NamespaceQuota { get; init; }

    [JsonInclude]
    [JsonRequired]
    internal RangePlacementQueue Placement { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal CatalogRemoval? Removal { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal ImmutableArray<LeadershipReceipt> Transfers { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal ImmutableArray<PlacementEvaluation> Evaluations { get; init; }

    internal PlacementEvaluation? PendingEvaluation => !Evaluations.IsDefaultOrEmpty && Evaluations[^1].Completed == 0 ? Evaluations[^1] : null;

    internal byte Format => byte.CreateChecked((Transfers.IsDefault ? 1 : 2) + (Evaluations.IsDefault ? 0 : 2));

    internal void Validate(CatalogCheckpoint checkpoint, Dictionary<Guid, RangeRoute> active)
    {
        Budget?.Validate();
        Removal?.Validate(checkpoint);
        Placement.Validate(checkpoint, Policy);
        LeadershipReceipt.Validate(checkpoint);
        PlacementEvaluation.Validate(checkpoint);
        Expansion?.Validate(checkpoint);
        NamespaceQuota?.Validate();
        if (!Policy.ValidSettings || Policy.Revision == 0 || Policy.Revision > checkpoint.Revision || Retired.IsDefault || Overlays.IsDefault || Capacity.IsDefault)
            throw new InvalidDataException("Invalid range catalog policy or missing metadata.");

        var retired = new HashSet<Guid>();
        foreach (var id in Retired)
        {
            if (id == Guid.Empty || active.ContainsKey(id) || !retired.Add(id))
                throw new InvalidDataException("Invalid retired range identity.");
        }

        var attempts = new HashSet<Guid>();
        ValidateOverlays(checkpoint, active, attempts);
        ValidateCapacity(checkpoint, attempts);
    }

    private static void ValidateScope(CatalogCheckpoint checkpoint, RangeCatalogCapacity capacity, HashSet<Guid> attempts)
    {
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
            if (reservation.Operation == Guid.Empty || !attempts.Add(reservation.Operation) || reservation.Amount <= 0 || reservation.Source == reservation.Target ||
                reservation.DebitIndex == 0 || !groups.Contains(reservation.Source) || !groups.Contains(reservation.Target))
                throw new InvalidDataException("Invalid in-flight grant.");

            total += reservation.Amount;
        }

        ValidateTerminals(checkpoint, capacity, attempts);
        if (total != capacity.Limit)
            throw new InvalidDataException("Grant accounting does not conserve capacity.");
    }

    private static void ValidateTerminals(CatalogCheckpoint checkpoint, RangeCatalogCapacity capacity, HashSet<Guid> attempts)
    {
        foreach (var terminal in capacity.Terminals)
        {
            var operation = terminal.Reservation;
            if (operation.Operation == Guid.Empty || !attempts.Add(operation.Operation) || operation.Amount <= 0 || operation.Amount > capacity.Limit ||
                operation.Source == operation.Target || operation.DebitIndex == 0 || operation.Source == Guid.Empty || operation.Target == Guid.Empty ||
                terminal.AppliedIndex == 0 || (terminal.Refunded && terminal.AppliedIndex <= operation.DebitIndex) || terminal.Revision == 0 ||
                terminal.Revision > checkpoint.Revision)
                throw new InvalidDataException("Invalid terminal grant proof.");
        }
    }

    private void ValidateCapacity(CatalogCheckpoint checkpoint, HashSet<Guid> attempts)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var capacity in Capacity)
        {
            if (string.IsNullOrEmpty(capacity.Namespace) || !names.Add(capacity.Namespace) || capacity.Limit <= 0 || capacity.Grants.IsDefault || capacity.Reservations.IsDefault ||
                capacity.Terminals.IsDefault)
                throw new InvalidDataException("Invalid capacity scope.");

            ValidateScope(checkpoint, capacity, attempts);
        }
    }

    private void ValidateOverlays(CatalogCheckpoint checkpoint, Dictionary<Guid, RangeRoute> active, HashSet<Guid> attempts)
    {
        var prefixes = new Dictionary<Guid, RangeCatalogOverlay>();
        foreach (var overlay in Overlays)
        {
            if (!active.TryGetValue(overlay.Parent, out var route) || route.Owner != overlay.Source || route.Epoch != overlay.Epoch || overlay.Source == overlay.Target ||
                overlay.Plan == Guid.Empty || overlay.Attempt == Guid.Empty || !attempts.Add(overlay.Attempt) || overlay.SourceConfig == 0 || overlay.TargetConfig == 0 ||
                overlay.Decision == 0 || overlay.Decision > checkpoint.Revision || overlay.Activation <= overlay.Ready || overlay.Ready == 0 || overlay.Freeze == 0 ||
                overlay.Digest is not { Length: 64 } || overlay.Digest.AsSpan().ContainsAnyExcept("0123456789abcdef".AsSpan()) || string.IsNullOrEmpty(overlay.Namespace))
                throw new InvalidDataException("Invalid activated range overlay.");

            RangeCatalogState.RequireReady(checkpoint, overlay.Target, overlay.Decision);
            try
            {
                var hash = RangePartitioner.Hash(overlay.Key);
                if (hash < route.Start || hash >= route.End)
                    throw new InvalidDataException("Activated prefix lies outside its parent.");

                if (prefixes.TryGetValue(overlay.Parent, out var previous) && (previous.Target != overlay.Target || previous.Plan != overlay.Plan ||
                                                                               previous.Decision >= overlay.Decision || previous.Activation >= overlay.Activation ||
                                                                               previous.Freeze >= overlay.Freeze || RangeTupleComparer.Compare(
                                                                                   RangePartitioner.Hash(previous.Key),
                                                                                   Encoding.UTF8.GetBytes(previous.Namespace),
                                                                                   Encoding.UTF8.GetBytes(previous.Key),
                                                                                   hash,
                                                                                   Encoding.UTF8.GetBytes(overlay.Namespace),
                                                                                   Encoding.UTF8.GetBytes(overlay.Key)) >= 0))
                    throw new InvalidDataException("Incompatible or regressing ownership prefixes.");

                prefixes[overlay.Parent] = overlay;
            }
            catch (ArgumentException error)
            {
                throw new InvalidDataException("Malformed overlay cursor.", error);
            }
        }
    }
}
