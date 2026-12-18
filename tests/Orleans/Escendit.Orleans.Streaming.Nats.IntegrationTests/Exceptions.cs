// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.IntegrationTests;

/// <summary>
/// Finds an exception of a type among an exception and its inner exceptions. Orleans may wrap the exceptions it
/// propagates from silos, so the tests look for the expected type anywhere in the chain.
/// </summary>
internal static class Exceptions
{
    /// <summary>
    /// Finds the first exception of a type in an exception chain, including aggregated exceptions.
    /// </summary>
    /// <typeparam name="T">The type of the exception.</typeparam>
    /// <param name="exception">The outermost exception.</param>
    /// <returns>The exception, or <see langword="null"/> if there is none.</returns>
    public static T? Find<T>(Exception? exception)
        where T : Exception =>
        exception switch
        {
            null => null,
            T found => found,
            AggregateException aggregate => aggregate.InnerExceptions
                .Select(Find<T>)
                .FirstOrDefault(found => found is not null),
            _ => Find<T>(exception.InnerException),
        };
}
