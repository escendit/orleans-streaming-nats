// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using System.Net.Mime;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using global::Orleans;
using global::Orleans.Runtime;
using global::Orleans.Streams;

/// <summary>
/// A CloudEvent fetched from JetStream, as Orleans caches and delivers it: one event per container.
/// </summary>
/// <remarks>
/// <para>
/// The CloudEvent isn't an Orleans-serializable type, so the container serializes it as a structured-mode JSON
/// CloudEvent (<see cref="JsonEventFormatter"/>), whatever formatter the provider uses for the event data. A copy
/// made by the Orleans serializer, for a consumer on another silo, decodes it again on first use, with
/// <see cref="CloudEventAttributes.KnownExtensions"/>. The container the receiver creates keeps the decoded instance.
/// </para>
/// <para>
/// The container carries no acknowledgement handle: it may be copied, and the receiver acks by the stream sequence of
/// <see cref="SequenceToken"/>. The serialized layout is part of the wire format: never renumber the <c>[Id]</c>s.
/// </para>
/// <para>
/// Consumers on the same silo get the same <see cref="CloudEvent"/> instance, so they must not change it.
/// </para>
/// </remarks>
[GenerateSerializer]
[Alias("Escendit.Orleans.Streaming.Nats.NatsBatchContainer")]
internal sealed class NatsBatchContainer : IBatchContainer
{
    /// <summary>
    /// The media type of the payload: the JSON event format.
    /// </summary>
    private const string PayloadMediaType = "application/cloudevents+json";

    private static readonly JsonEventFormatter PayloadFormatter = new();

    [Id(2)]
    private byte[] _payload;

    [NonSerialized]
    private CloudEvent? _cloudEvent;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsBatchContainer"/> class.
    /// </summary>
    /// <param name="streamId">The stream the event is delivered on.</param>
    /// <param name="sequenceToken">The sequence token.</param>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <exception cref="ArgumentNullException"><paramref name="sequenceToken"/> or <paramref name="cloudEvent"/> is
    /// <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="cloudEvent"/> is missing a required attribute.</exception>
    public NatsBatchContainer(StreamId streamId, NatsStreamSequenceToken sequenceToken, CloudEvent cloudEvent)
    {
        ArgumentNullException.ThrowIfNull(sequenceToken);
        ArgumentNullException.ThrowIfNull(cloudEvent);

        StreamId = streamId;
        SequenceToken = sequenceToken;
        _payload = PayloadFormatter.EncodeStructuredModeMessage(cloudEvent, out _).ToArray();
        _cloudEvent = cloudEvent;
    }

    /// <inheritdoc />
    [Id(0)]
    public StreamId StreamId { get; private set; }

    /// <summary>
    /// Gets the sequence token.
    /// </summary>
    /// <value>The sequence token, with the stream sequence of the message.</value>
    [Id(1)]
    public NatsStreamSequenceToken SequenceToken { get; private set; }

    /// <summary>
    /// Gets the CloudEvent.
    /// </summary>
    /// <value>The CloudEvent; decoded from the payload on first use in a copy.</value>
    public CloudEvent CloudEvent =>
        _cloudEvent ??= PayloadFormatter.DecodeStructuredModeMessage(
            _payload,
            new ContentType(PayloadMediaType),
            CloudEventAttributes.KnownExtensions);

    /// <inheritdoc />
    StreamSequenceToken IBatchContainer.SequenceToken => SequenceToken;

    /// <inheritdoc />
    public IEnumerable<Tuple<T, StreamSequenceToken>> GetEvents<T>()
    {
        if (CloudEvent is T item)
        {
            yield return Tuple.Create(item, (StreamSequenceToken)SequenceToken);
        }
    }

    /// <inheritdoc />
    /// <returns><see langword="false"/>: the trace context travels in the CloudEvent attributes.</returns>
    public bool ImportRequestContext() => false;
}
