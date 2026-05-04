package kotlinx.coroutines

import kotlinx.coroutines.selects.*

/**
 * Awaitable value is a non-blocking cancellable future.
 */
@OptIn(ExperimentalSubclassOptIn::class)
@SubclassOptInRequired(InternalForInheritanceCoroutinesApi::class)
public interface Awaitable<out T> {
    /**
     * Awaits for completion of this value without blocking the thread and returns the resulting value or throws
     * the exception if the deferred was cancelled.
     *
     * Unless the calling coroutine is cancelled, [await] will return the same result on each invocation:
     * if the [Awaitable] completed successfully, [await] will return the same value every time;
     * if the [Awaitable] completed exceptionally, [await] will rethrow the same exception.
     *
     * This suspending function is itself cancellable: if the [Job] of the current coroutine is cancelled or completed
     * while this suspending function is waiting, this function immediately resumes with [CancellationException].
     *
     * This means that [await] can throw [CancellationException] in two cases:
     * - if the coroutine in which [await] was called got cancelled,
     * - or if the [Awaitable] itself got completed with a [CancellationException].
     *
     * In both cases, the [CancellationException] will cancel the coroutine calling [await], unless it's caught.
     * The following idiom may be helpful to avoid this:
     *