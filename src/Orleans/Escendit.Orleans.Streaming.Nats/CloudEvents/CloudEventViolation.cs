// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// A CloudEvent attribute that a validator checks, and what is wrong with it.
/// </summary>
/// <remarks>
/// Only the validators create violations; <see langword="default"/> has no <see cref="AttributeName"/>.
/// </remarks>
/// <param name="AttributeName">The name of the attribute, for example <c>partitionkey</c>.</param>
/// <param name="Kind">What is wrong with the attribute.</param>
public readonly record struct CloudEventViolation(string AttributeName, CloudEventViolationKind Kind)
{
    /// <summary>
    /// Describes the violation. The description names the attribute, never its value, so it is safe to log.
    /// </summary>
    /// <returns>The description, for example <c>CloudEvent attribute 'partitionkey' is missing.</c>.</returns>
    public override string ToString() => $"CloudEvent attribute '{AttributeName}' {Describe(Kind)}.";

    private static string Describe(CloudEventViolationKind kind) => kind switch
    {
        CloudEventViolationKind.Missing => "is missing",
        CloudEventViolationKind.Empty => "is empty",
        CloudEventViolationKind.WrongType => "has the wrong type",
        CloudEventViolationKind.InvalidFormat => "has the wrong format",
        _ => "is invalid",
    };
}
