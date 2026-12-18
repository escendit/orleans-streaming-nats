// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

/// <summary>
/// Why a NATS message can't be decoded as a CloudEvent.
/// </summary>
internal enum NatsCloudEventDecodeFailureKind
{
    /// <summary>
    /// The message is in neither content mode: it has no headers, or neither a structured <c>Content-Type</c> nor a
    /// <c>ce-</c> header.
    /// </summary>
    UnknownContentMode,

    /// <summary>
    /// The <c>Content-Type</c> is the CloudEvents media type, but not the JSON event format; for example,
    /// <c>application/cloudevents-batch+json</c> or <c>application/cloudevents+avro</c>. The name is
    /// <c>Content-Type</c>.
    /// </summary>
    UnsupportedContentType,

    /// <summary>
    /// The message has <c>ce-</c> headers, but no <c>ce-specversion</c>. The name is <c>ce-specversion</c>.
    /// </summary>
    MissingSpecVersion,

    /// <summary>
    /// The CloudEvents SDK doesn't support the spec version. The name is <c>specversion</c>.
    /// </summary>
    UnsupportedSpecVersion,

    /// <summary>
    /// A <c>ce-</c> header has more than one value, or more than one header maps to the same attribute because the
    /// names differ only in case. The name is the header name.
    /// </summary>
    DuplicateHeader,

    /// <summary>
    /// A <c>ce-</c> header value isn't correctly percent-encoded or quoted, or isn't valid UTF-8. The name is the
    /// header name.
    /// </summary>
    MalformedHeaderValue,

    /// <summary>
    /// The CloudEvents SDK rejects an attribute: its name isn't a valid attribute name, or its value can't be
    /// parsed as the attribute's type, such as a <c>time</c> that isn't an RFC 3339 timestamp. The name is the
    /// attribute name.
    /// </summary>
    InvalidAttribute,

    /// <summary>
    /// A binary-mode message has no <c>id</c>, <c>source</c>, or <c>type</c>. The name is the attribute name.
    /// </summary>
    MissingRequiredAttribute,

    /// <summary>
    /// The body can't be decoded: a structured-mode body that isn't a valid JSON CloudEvent, or binary-mode data
    /// that doesn't match its content type. There's no name.
    /// </summary>
    MalformedPayload,
}
