// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// A CloudEvent attribute that the envelope requires, and what is wrong with it.
/// </summary>
/// <param name="AttributeName">The name of the attribute, for example <c>partitionkey</c>.</param>
/// <param name="Kind">What is wrong with the attribute.</param>
internal readonly record struct CloudEventEnvelopeViolation(string AttributeName, CloudEventEnvelopeViolationKind Kind)
{
    /// <summary>
    /// Describes the violation. The description names the attribute, never its value, so it is safe to log.
    /// </summary>
    /// <returns>The description, for example <c>CloudEvent attribute 'partitionkey' is missing.</c>.</returns>
    public override string ToString() => $"CloudEvent attribute '{AttributeName}' {Describe(Kind)}.";

    private static string Describe(CloudEventEnvelopeViolationKind kind) => kind switch
    {
        CloudEventEnvelopeViolationKind.Missing => "is missing",
        CloudEventEnvelopeViolationKind.Empty => "is empty",
        CloudEventEnvelopeViolationKind.WrongType => "has the wrong type",
        CloudEventEnvelopeViolationKind.InvalidFormat => "has the wrong format",
        _ => "is invalid",
    };
}
