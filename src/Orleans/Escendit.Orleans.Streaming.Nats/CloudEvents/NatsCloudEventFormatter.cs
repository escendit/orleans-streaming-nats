// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.CloudEvents;

using System.Net.Mime;
using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;
using NATS.Client.Core;

/// <summary>
/// Maps CloudEvents to and from NATS messages, following the CloudEvents NATS protocol binding.
/// </summary>
/// <remarks>
/// <para>
/// <see cref="Encode(CloudEvent)"/> always uses binary mode: every attribute, including <c>specversion</c> and the
/// extensions, is a <c>ce-&lt;name&gt;</c> header with the attribute's canonical string representation,
/// percent-encoded with <see cref="NatsHeaderValueEncoding"/>. <c>datacontenttype</c> is also written as
/// <c>Content-Type</c>, and <c>id</c> as <c>Nats-Msg-Id</c>, which JetStream uses to drop duplicates. The body is the
/// event data, encoded by the <see cref="CloudEventFormatter"/>.
/// </para>
/// <para>
/// <see cref="Decode(NatsHeaders?, ReadOnlyMemory{byte})"/> reads both modes. A <c>Content-Type</c> with the
/// CloudEvents media type (<c>application/cloudevents</c>, matched case-insensitively) means structured mode, which
/// must be the JSON event format; anything else with a <c>ce-</c> header is binary mode. Header names are matched
/// case-insensitively, and in binary mode <c>ce-datacontenttype</c> wins over <c>Content-Type</c>. A message that
/// can't be decoded gives a <see cref="NatsCloudEventDecodeFailure"/>, never an exception.
/// </para>
/// <para>
/// Decoding passes <see cref="CloudEventAttributes.KnownExtensions"/> to the CloudEvents SDK, so known extensions
/// keep their type. An unknown <c>ce-</c> header becomes a string extension. An empty body in binary mode means the
/// event has no data.
/// </para>
/// <para>
/// The formatter doesn't check the envelope; <see cref="CloudEventEnvelopeValidator"/> does.
/// </para>
/// </remarks>
internal sealed class NatsCloudEventFormatter
{
    /// <summary>
    /// The prefix of the header names of CloudEvent attributes in binary mode.
    /// </summary>
    internal const string AttributeHeaderPrefix = "ce-";

    /// <summary>
    /// The name of the header that holds the content type.
    /// </summary>
    internal const string ContentTypeHeader = "Content-Type";

    /// <summary>
    /// The name of the header JetStream uses to drop duplicate messages.
    /// </summary>
    internal const string MessageIdHeader = "Nats-Msg-Id";

    /// <summary>
    /// The CloudEvents media type: a <c>Content-Type</c> that starts with it means structured mode.
    /// </summary>
    private const string CloudEventsMediaType = "application/cloudevents";

    /// <summary>
    /// The media type of the JSON event format.
    /// </summary>
    private const string CloudEventsJsonMediaType = "application/cloudevents+json";

    private const string SpecVersionAttribute = "specversion";

    private const string SpecVersionHeader = AttributeHeaderPrefix + SpecVersionAttribute;

    private readonly CloudEventFormatter _formatter;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsCloudEventFormatter"/> class.
    /// </summary>
    /// <param name="formatter">The formatter for the event data in binary mode and for structured mode, or
    /// <see langword="null"/> for a <see cref="JsonEventFormatter"/>.</param>
    public NatsCloudEventFormatter(CloudEventFormatter? formatter = null)
    {
        _formatter = formatter ?? new JsonEventFormatter();
    }

    /// <summary>
    /// Encodes a CloudEvent as a NATS message in binary mode.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <returns>The headers and the body.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="cloudEvent"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="cloudEvent"/> is missing an attribute the CloudEvents SDK
    /// requires.</exception>
    public NatsCloudEventMessage Encode(CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);
        if (!cloudEvent.IsValid)
        {
            throw new ArgumentException("The CloudEvent is missing a required attribute.", nameof(cloudEvent));
        }

        var headers = new NatsHeaders
        {
            [SpecVersionHeader] = cloudEvent.SpecVersion.VersionId,
        };

        foreach (var (attribute, value) in cloudEvent.GetPopulatedAttributes())
        {
            headers[AttributeHeaderPrefix + attribute.Name] = NatsHeaderValueEncoding.Encode(attribute.Format(value));
        }

        // The CloudEvents SDK only accepts an RFC 2046 content type, which is printable US-ASCII, so it's a valid
        // header value as it is.
        if (cloudEvent.DataContentType is { } dataContentType)
        {
            headers[ContentTypeHeader] = dataContentType;
        }

        headers[MessageIdHeader] = NatsHeaderValueEncoding.Encode(cloudEvent.Id!);

        return new(headers, _formatter.EncodeBinaryModeEventData(cloudEvent));
    }

    /// <summary>
    /// Decodes a NATS message as a CloudEvent, in binary or structured mode.
    /// </summary>
    /// <param name="headers">The message headers, or <see langword="null"/> if the message has none.</param>
    /// <param name="data">The message body.</param>
    /// <returns>The CloudEvent, or why the message can't be decoded.</returns>
    public NatsCloudEventDecodeResult Decode(NatsHeaders? headers, ReadOnlyMemory<byte> data)
    {
        if (headers is null || headers.Count == 0)
        {
            return NatsCloudEventDecodeResult.Failed(NatsCloudEventDecodeFailureKind.UnknownContentMode);
        }

        if (IndexHeaders(headers, out var attributeHeaders, out var contentType) is { } duplicate)
        {
            return duplicate;
        }

        if (contentType is not null
            && contentType.StartsWith(CloudEventsMediaType, StringComparison.OrdinalIgnoreCase))
        {
            return DecodeStructured(contentType, data);
        }

        if (attributeHeaders.Count == 0)
        {
            return NatsCloudEventDecodeResult.Failed(NatsCloudEventDecodeFailureKind.UnknownContentMode);
        }

        return DecodeBinary(attributeHeaders, contentType, data);
    }

    /// <summary>
    /// Collects the <c>ce-</c> headers by attribute name and the <c>Content-Type</c>, both case-insensitively.
    /// </summary>
    /// <returns>A failure if a <c>ce-</c> header or <c>Content-Type</c> has more than one value; otherwise,
    /// <see langword="null"/>.</returns>
    private static NatsCloudEventDecodeResult? IndexHeaders(
        NatsHeaders headers,
        out Dictionary<string, (string HeaderName, string Value)> attributeHeaders,
        out string? contentType)
    {
        attributeHeaders = new(StringComparer.OrdinalIgnoreCase);
        contentType = null;
        var contentTypeSeen = false;

        foreach (var (name, values) in headers)
        {
            if (name.StartsWith(AttributeHeaderPrefix, StringComparison.OrdinalIgnoreCase))
            {
                if (values.Count != 1 || !attributeHeaders.TryAdd(name[AttributeHeaderPrefix.Length..], (name, values[0] ?? string.Empty)))
                {
                    return NatsCloudEventDecodeResult.Failed(NatsCloudEventDecodeFailureKind.DuplicateHeader, name);
                }
            }
            else if (name.Equals(ContentTypeHeader, StringComparison.OrdinalIgnoreCase))
            {
                if (values.Count != 1 || contentTypeSeen)
                {
                    return NatsCloudEventDecodeResult.Failed(NatsCloudEventDecodeFailureKind.DuplicateHeader, name);
                }

                contentTypeSeen = true;
                contentType = values[0]?.Trim();
            }
        }

        return null;
    }

    private static bool TrySetAttribute(CloudEvent cloudEvent, string attributeName, string value)
    {
        try
        {
            cloudEvent.SetAttributeFromString(attributeName, value);
            return true;
        }
        catch (Exception exception) when (exception is ArgumentException or FormatException)
        {
            return false;
        }
    }

    private static string? MissingRequiredAttribute(CloudEvent cloudEvent)
    {
        var specVersion = cloudEvent.SpecVersion;
        foreach (var attribute in specVersion.RequiredAttributes)
        {
            if (cloudEvent[attribute] is null)
            {
                return attribute.Name;
            }
        }

        return null;
    }

    /// <summary>
    /// Lower-cases the ASCII letters of a header name: NATS header names are case-insensitive, and CloudEvent
    /// attribute names are lower-case. Other characters stay as they are, so the CloudEvents SDK rejects them.
    /// </summary>
    private static string ToLowerAscii(string name) =>
        string.Create(name.Length, name, static (span, source) =>
        {
            for (var i = 0; i < source.Length; i++)
            {
                span[i] = char.IsAsciiLetterUpper(source[i]) ? (char)(source[i] | 0x20) : source[i];
            }
        });

    private NatsCloudEventDecodeResult DecodeStructured(string contentType, ReadOnlyMemory<byte> data)
    {
        var mediaType = contentType.Split(';', 2)[0].Trim();
        if (!mediaType.Equals(CloudEventsMediaType, StringComparison.OrdinalIgnoreCase)
            && !mediaType.Equals(CloudEventsJsonMediaType, StringComparison.OrdinalIgnoreCase))
        {
            return NatsCloudEventDecodeResult.Failed(
                NatsCloudEventDecodeFailureKind.UnsupportedContentType,
                ContentTypeHeader);
        }

        ContentType parsedContentType;
        try
        {
            parsedContentType = new ContentType(contentType);
        }
        catch (FormatException)
        {
            return NatsCloudEventDecodeResult.Failed(
                NatsCloudEventDecodeFailureKind.UnsupportedContentType,
                ContentTypeHeader);
        }

        try
        {
            var cloudEvent = _formatter.DecodeStructuredModeMessage(
                data,
                parsedContentType,
                CloudEventAttributes.KnownExtensions);
            return NatsCloudEventDecodeResult.Success(cloudEvent);
        }
        catch (Exception exception) when (exception is ArgumentException or FormatException or JsonException)
        {
            return NatsCloudEventDecodeResult.Failed(NatsCloudEventDecodeFailureKind.MalformedPayload);
        }
    }

    private NatsCloudEventDecodeResult DecodeBinary(
        Dictionary<string, (string HeaderName, string Value)> attributeHeaders,
        string? contentType,
        ReadOnlyMemory<byte> data)
    {
        if (!attributeHeaders.TryGetValue(SpecVersionAttribute, out var specVersionHeader))
        {
            return NatsCloudEventDecodeResult.Failed(
                NatsCloudEventDecodeFailureKind.MissingSpecVersion,
                SpecVersionHeader);
        }

        if (!NatsHeaderValueEncoding.TryDecode(specVersionHeader.Value, out var specVersionId))
        {
            return NatsCloudEventDecodeResult.Failed(
                NatsCloudEventDecodeFailureKind.MalformedHeaderValue,
                specVersionHeader.HeaderName);
        }

        if (CloudEventsSpecVersion.FromVersionId(specVersionId) is not { } specVersion)
        {
            return NatsCloudEventDecodeResult.Failed(
                NatsCloudEventDecodeFailureKind.UnsupportedSpecVersion,
                SpecVersionAttribute);
        }

        var cloudEvent = new CloudEvent(specVersion, CloudEventAttributes.KnownExtensions);
        foreach (var (key, (headerName, headerValue)) in attributeHeaders)
        {
            if (key.Equals(SpecVersionAttribute, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (!NatsHeaderValueEncoding.TryDecode(headerValue, out var value))
            {
                return NatsCloudEventDecodeResult.Failed(
                    NatsCloudEventDecodeFailureKind.MalformedHeaderValue,
                    headerName);
            }

            var attributeName = ToLowerAscii(key);
            if (!TrySetAttribute(cloudEvent, attributeName, value))
            {
                return NatsCloudEventDecodeResult.Failed(
                    NatsCloudEventDecodeFailureKind.InvalidAttribute,
                    attributeName);
            }
        }

        if (cloudEvent.DataContentType is null
            && contentType is not null
            && !TrySetAttribute(cloudEvent, specVersion.DataContentTypeAttribute.Name, contentType))
        {
            return NatsCloudEventDecodeResult.Failed(
                NatsCloudEventDecodeFailureKind.InvalidAttribute,
                specVersion.DataContentTypeAttribute.Name);
        }

        if (MissingRequiredAttribute(cloudEvent) is { } missing)
        {
            return NatsCloudEventDecodeResult.Failed(NatsCloudEventDecodeFailureKind.MissingRequiredAttribute, missing);
        }

        if (!data.IsEmpty && !TryDecodeData(cloudEvent, data))
        {
            return NatsCloudEventDecodeResult.Failed(NatsCloudEventDecodeFailureKind.MalformedPayload);
        }

        return NatsCloudEventDecodeResult.Success(cloudEvent);
    }

    private bool TryDecodeData(CloudEvent cloudEvent, ReadOnlyMemory<byte> data)
    {
        try
        {
            _formatter.DecodeBinaryModeEventData(data, cloudEvent);
            return true;
        }
        catch (Exception exception) when (exception is ArgumentException or FormatException or JsonException)
        {
            return false;
        }
    }
}
