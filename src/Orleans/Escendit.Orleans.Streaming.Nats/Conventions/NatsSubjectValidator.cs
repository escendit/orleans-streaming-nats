// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Conventions;

using CloudNative.CloudEvents;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;

/// <summary>
/// Checks that the attributes of a CloudEvent make a valid NATS subject, without building it, and reports every
/// violation, not only the first.
/// </summary>
/// <remarks>
/// <para>
/// The subject is <c>{SubjectPrefix}.{partition}.{organization}.{domain}.{entity}.{event}.v{major}.{subject}</c>. The
/// validator checks, in this order:
/// </para>
/// <list type="bullet">
/// <item><description><c>type</c>: <see cref="TypePrefix"/> followed by <c>{domain}.{entity}.{event}.v{major}</c>,
/// where every token is a valid subject token and <c>{major}</c> is an ASCII number without leading zeros, such as
/// <c>0</c>, <c>1</c>, or <c>12</c>.</description></item>
/// <item><description><c>organization</c>: a single subject token.</description></item>
/// <item><description><c>subject</c>, the aggregate ID: a single subject token.</description></item>
/// </list>
/// <para>
/// An attribute that is missing, blank, or not a string is reported as <see cref="CloudEventViolationKind.Missing"/>,
/// <see cref="CloudEventViolationKind.Empty"/>, or <see cref="CloudEventViolationKind.WrongType"/>, as
/// <see cref="CloudEventEnvelopeValidator"/> reports it. A string that breaks the rules above is
/// <see cref="CloudEventViolationKind.InvalidFormat"/>. The subject prefix and the partition count don't affect
/// whether a subject is valid, so the validator doesn't need them.
/// </para>
/// <para>
/// The provider checks the subject last, after the envelope, the organization, and the stream mapping, with the same
/// rules. With the default mapper an invalid <c>type</c>, <c>organization</c>, or <c>subject</c> is already rejected
/// by the mapping; this validator finds those events too. The <c>partitionkey</c> extension is part of the envelope,
/// so check events with both validators.
/// </para>
/// </remarks>
public sealed class NatsSubjectValidator
{
    /// <summary>
    /// Initializes a new instance of the <see cref="NatsSubjectValidator"/> class.
    /// </summary>
    /// <param name="typePrefix">The prefix every CloudEvent <c>type</c> must start with: one or more
    /// <c>.</c>-separated subject tokens followed by <c>.</c>. Defaults to <c>com.escendit.</c>, the provider's
    /// default; pass the provider's <see cref="NatsStreamOptions.TypePrefix"/> if you changed it.</param>
    /// <exception cref="ArgumentNullException"><paramref name="typePrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="typePrefix"/> is invalid.</exception>
    public NatsSubjectValidator(string typePrefix = NatsStreamOptions.DefaultTypePrefix)
    {
        ArgumentNullException.ThrowIfNull(typePrefix);

        var violation = NatsSubjectBuilder.GetTypePrefixViolation(typePrefix);
        if (violation is not null)
        {
            throw new ArgumentException($"Type prefix '{typePrefix}' {violation}.", nameof(typePrefix));
        }

        TypePrefix = typePrefix;
    }

    /// <summary>
    /// Gets the type prefix.
    /// </summary>
    /// <value>The prefix every CloudEvent <c>type</c> must start with, for example <c>com.escendit.</c>.</value>
    public string TypePrefix { get; }

    /// <summary>
    /// Returns whether a value is a valid NATS subject token, such as an organization or an aggregate ID.
    /// </summary>
    /// <param name="token">The value.</param>
    /// <returns><see langword="true"/> if the value is a valid token; <see langword="false"/> if it is
    /// <see langword="null"/> or empty, or contains <c>.</c>, <c>*</c>, <c>&gt;</c>, whitespace, or an invisible
    /// format character such as U+200B.</returns>
    public static bool IsValidToken(string? token) => SubjectToken.IsValid(token);

    /// <summary>
    /// Validates the attributes of a CloudEvent that go into its NATS subject.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <returns>The result, with every violation in the order the attributes are checked.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="cloudEvent"/> is <see langword="null"/>.</exception>
    public CloudEventValidationResult Validate(CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);

        var specVersion = cloudEvent.SpecVersion;
        List<CloudEventViolation>? violations = null;

        var typeName = specVersion.TypeAttribute.Name;
        if (CloudEventEnvelopeValidator.CheckString(cloudEvent, typeName, ref violations) is { } type
            && NatsEventType.GetViolation(type, TypePrefix) is not null)
        {
            CloudEventEnvelopeValidator.Add(ref violations, typeName, CloudEventViolationKind.InvalidFormat);
        }

        CheckToken(cloudEvent, CloudEventAttributes.Organization, ref violations);
        CheckToken(cloudEvent, specVersion.SubjectAttribute.Name, ref violations);

        return CloudEventValidationResult.FromViolations(violations);
    }

    private static void CheckToken(
        CloudEvent cloudEvent,
        string attributeName,
        ref List<CloudEventViolation>? violations)
    {
        if (CloudEventEnvelopeValidator.CheckString(cloudEvent, attributeName, ref violations) is { } token
            && !SubjectToken.IsValid(token))
        {
            CloudEventEnvelopeValidator.Add(ref violations, attributeName, CloudEventViolationKind.InvalidFormat);
        }
    }
}
