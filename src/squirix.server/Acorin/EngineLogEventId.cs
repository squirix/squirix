namespace Squirix.Server.Acorin;

/// <summary>Identifies an Acorin diagnostic event.</summary>
/// <param name="Id">Numeric identifier used by monitoring.</param>
/// <param name="Name">Typed event name.</param>
internal readonly record struct EngineLogEventId(int Id, string? Name = null);
