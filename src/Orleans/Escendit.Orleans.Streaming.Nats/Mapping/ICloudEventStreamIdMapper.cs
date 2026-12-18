// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Mapping;

using CloudNative.CloudEvents;
using global::Orleans.Runtime;
using global::Orleans.Streams;

/// <summary>
/// Maps a CloudEvent to the Orleans stream it is delivered on.
/// </summary>
/// <remarks>
/// <para>
/// <see cref="DefaultCloudEventStreamIdMapper"/> is the default: one stream namespace per event type, and one stream
/// key per aggregate. Replace it to map events to streams differently.
/// </para>
/// <para>
/// This isn't the Orleans <see cref="IStreamIdMapper"/>. That interface maps a <see cref="StreamId"/> to the key of
/// an implicitly subscribed grain, one step later. The two compose: this mapper turns a CloudEvent into a
/// <see cref="StreamId"/>, and the Orleans mapper turns the <see cref="StreamId"/> into a grain key.
/// </para>
/// <para>
/// The provider's queue mapper expects the shape of <see cref="DefaultCloudEventStreamIdMapper"/>. An implementation
/// that changes the namespace or the key shape needs a matching queue mapper as well.
/// </para>
/// </remarks>
/// <seealso cref="IStreamIdMapper"/>
public interface ICloudEventStreamIdMapper
{
    /// <summary>
    /// Gets the stream a CloudEvent is delivered on.
    /// </summary>
    /// <param name="cloudEvent">The CloudEvent.</param>
    /// <returns>The stream identifier.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="cloudEvent"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The CloudEvent can't be mapped to a stream.</exception>
    StreamId GetStreamId(CloudEvent cloudEvent);
}
