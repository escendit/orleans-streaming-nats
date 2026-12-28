// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// The result of <see cref="CloudEventEnvelopeValidator.Validate(CloudNative.CloudEvents.CloudEvent)"/> and
/// <see cref="Conventions.NatsSubjectValidator.Validate(CloudNative.CloudEvents.CloudEvent)"/>: every violation, not
/// only the first.
/// </summary>
public sealed class CloudEventValidationResult
{
    private CloudEventValidationResult(IReadOnlyList<CloudEventViolation> violations)
    {
        Violations = violations;
    }

    /// <summary>
    /// Gets the result of a valid event.
    /// </summary>
    /// <value>A result without violations.</value>
    public static CloudEventValidationResult Valid { get; } = new([]);

    /// <summary>
    /// Gets a value indicating whether the event is valid.
    /// </summary>
    /// <value><see langword="true"/> if there are no violations.</value>
    public bool IsValid => Violations.Count == 0;

    /// <summary>
    /// Gets the violations.
    /// </summary>
    /// <value>The violations, in the order the validator checks the attributes; empty if the event is valid.</value>
    public IReadOnlyList<CloudEventViolation> Violations { get; }

    /// <summary>
    /// Creates the result for a list of violations.
    /// </summary>
    /// <param name="violations">The violations, or <see langword="null"/> if there are none. The validator only
    /// creates the list when it adds a violation, so a list is never empty.</param>
    /// <returns>The result; <see cref="Valid"/> if there are no violations.</returns>
    internal static CloudEventValidationResult FromViolations(List<CloudEventViolation>? violations) =>
        violations is null ? Valid : new(violations.AsReadOnly());
}
