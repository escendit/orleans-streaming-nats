// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests;

using global::Orleans.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

/// <summary>
/// Tests that the provider's exceptions keep their type and message through the Orleans serializer, so a producer
/// behind a grain call can still catch them: <see cref="OrganizationMismatchException"/>,
/// <see cref="StreamMappingMismatchException"/>, and <see cref="NatsPublishException"/>.
/// </summary>
public sealed class ExceptionSerializationTests : IDisposable
{
    private readonly ServiceProvider _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    /// <summary>
    /// Gets the type of every exception the publish path throws. The theory data holds the types, not instances,
    /// because xUnit can serialize a <see cref="Type"/> but not an <see cref="Exception"/>.
    /// </summary>
    /// <returns>The exception types.</returns>
    public static TheoryData<Type> ExceptionTypes() =>
    [
        typeof(OrganizationMismatchException),
        typeof(StreamMappingMismatchException),
        typeof(NatsPublishException),
    ];

    /// <summary>
    /// An exception survives a round trip through the Orleans serializer with its type and message.
    /// </summary>
    /// <param name="exceptionType">The exception type; it has a constructor that takes the message.</param>
    [Theory]
    [MemberData(nameof(ExceptionTypes))]
    public void ExceptionRoundTripsWithTypeAndMessage(Type exceptionType)
    {
        ArgumentNullException.ThrowIfNull(exceptionType);
        var exception = (Exception)Activator.CreateInstance(exceptionType, "the message")!;
        var serializer = _services.GetRequiredService<Serializer>();

        var copy = serializer.Deserialize<Exception>(serializer.SerializeToArray<Exception>(exception));

        Assert.IsType(exceptionType, copy);
        Assert.Equal(exception.Message, copy.Message);
    }

    /// <inheritdoc />
    public void Dispose() => _services.Dispose();
}
