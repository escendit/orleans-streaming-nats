// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// Why a NATS message can't be decoded as a CloudEvent, and the header or attribute it's about.
/// </summary>
/// <param name="Kind">Why the message can't be decoded.</param>
/// <param name="Name">The header or attribute name, as <see cref="NatsCloudEventDecodeFailureKind"/> describes for
/// each kind; <see langword="null"/> if the failure isn't about a single header or attribute.</param>
internal readonly record struct NatsCloudEventDecodeFailure(NatsCloudEventDecodeFailureKind Kind, string? Name)
{
    /// <summary>
    /// Describes the failure. The description names the header or attribute, never its value, so it is safe to log.
    /// </summary>
    /// <returns>The description, for example <c>NATS message isn't a valid CloudEvent: the value of 'ce-time' is
    /// malformed.</c>.</returns>
    public override string ToString() => $"NATS message isn't a valid CloudEvent: {Describe(Kind, Name)}.";

    private static string Describe(NatsCloudEventDecodeFailureKind kind, string? name) => kind switch
    {
        NatsCloudEventDecodeFailureKind.UnknownContentMode => "it is in neither binary nor structured mode",
        NatsCloudEventDecodeFailureKind.UnsupportedContentType => $"the content type in '{name}' isn't supported",
        NatsCloudEventDecodeFailureKind.MissingSpecVersion => $"header '{name}' is missing",
        NatsCloudEventDecodeFailureKind.UnsupportedSpecVersion => $"the '{name}' isn't supported",
        NatsCloudEventDecodeFailureKind.DuplicateHeader => $"header '{name}' has more than one value",
        NatsCloudEventDecodeFailureKind.MalformedHeaderValue => $"the value of header '{name}' is malformed",
        NatsCloudEventDecodeFailureKind.InvalidAttribute => $"attribute '{name}' is invalid",
        NatsCloudEventDecodeFailureKind.MissingRequiredAttribute => $"attribute '{name}' is missing",
        NatsCloudEventDecodeFailureKind.MalformedPayload => "the payload is malformed",
        _ => "it is invalid",
    };
}
