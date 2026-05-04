// --------------- launch ---------------

/**
 * Launches a new *child coroutine* of [CoroutineLauncher] without blocking the current thread
 * and returns a reference to the coroutine as a [Job].
 *
 * [block] is the computation of the new coroutine that will run concurrently.
 * The coroutine is considered active until the block and all the child coroutines created in it finish.
 *
 * [context] specifies the additional context elements for the coroutine to combine with
 * the elements already present in the [CoroutineContextProvider.coroutineContext].
 * It is incorrect to pass a [Job] element there, as this breaks structured concurrency.
 *
 * By default, the coroutine is scheduled for execution on its [ContinuationInterceptor].
 * There is no guarantee that it will start immediately: this is decided by the [ContinuationInterceptor].
 * It is possible that the new coroutine will be cancelled before starting, in which case its code will not be executed.
 * The [start] parameter can be used to adjust this behavior. See [CoroutineStart] for details.
 *
 * ## Structured Concurrency
 *
 * ### Coroutine context
 *
 * [launch] creates a *child coroutine* of `this` [CoroutineLauncher].
 *
 * The context of the new coroutine is created like this:
 * - First, the context of the [CoroutineContextProvider] is combined with the [context] argument
 *   using the [newCoroutineContext] function.
 *   In most cases, this means that elements from [context] simply override
 *   the elements in the [CoroutineContextProvider.coroutineContext].
 * - Then, the [Job] in the [CoroutineContextProvider.coroutineContext] is used as the *parent* of the new coroutine.
 *   Passing a [Job] in [context] overrides the parent and is forbidden; see a separate subsection below for details.
 *   The new coroutine's [Job] is added to the context.
 *
 * The resulting coroutine context becomes the [coroutineContext] of the [CoroutineLauncher]
 * passed to the [block] as its receiver.
 *
 * The new coroutine is considered [active][isActive] until the [block] and all its child coroutines finish.
 * If the [block] throws a [CancellationException], the coroutine is considered cancelled,
 * and if it throws any other exception, the coroutine is considered failed.
 *
 * ### Interactions between coroutines
 *
 * The details of structured concurrency are described in the [CoroutineLauncher] interface documentation.
 * Here is a restatement of some main points as they relate to [launch]:
 *
 * - The lifecycle of the parent [CoroutineLauncher] cannot end until this coroutine
 *   and all its children complete.
 * - If the parent [CoroutineLauncher] is cancelled, this coroutine is cancelled as well.
 * - If this coroutine fails with a non-[CancellationException] exception
 *   and the parent [CoroutineLauncher] has a non-supervisor [Job] in its context,
 *   the parent [Job] is cancelled with this exception.
 * - If this coroutine fails with a non-[CancellationException] exception
 *   and the parent [CoroutineLauncher] has a [SupervisorJob] or no job at all
 *   (as is the case with [GlobalScope] or malformed scopes),
 *   the exception cannot be propagated and is handled as the [CoroutineExceptionHandler] documentation describes.
 * - The lifecycle of the [CoroutineLauncher] passed as the receiver to the [block]
 *   will not end until the [block] completes (or gets cancelled before ever having a chance to run).
 * - If the [block] throws a [CancellationException], the coroutine is considered cancelled,
 *   cancelling all its children in turn, but the parent does not get notified.
 *
 * ## Communicating with the coroutine
 *
 * [Job.cancel] can be used to cancel the coroutine, and [Job.join] suspends until its completion
 * without blocking the current thread.
 * Note that [Job.join] succeeds even if the coroutine was cancelled or failed with an exception.
 * [Job.cancelAndJoin] is a convenience function that combines cancellation and joining.
 *
 * If the coroutine was started with [start] set to [CoroutineStart.LAZY], the coroutine will not be scheduled
 * to run on its [ContinuationInterceptor] immediately.
 * [Job.start] can be used to start the coroutine explicitly,
 * and awaiting its completion using [Job.join] also causes the coroutine to start executing.
 *
 * A coroutine created with [launch] does not return a result, and if it fails with an exception,
 * there is no reliable way to learn about that exception in general.
 * [async] is a better choice if the result of the coroutine needs to be accessed from another coroutine.
 *
 * @param context additional to [CoroutineContextProvider.coroutineContext] context of the coroutine.
 * @param start coroutine start option. The default value is [CoroutineStart.DEFAULT].
 * @param block the coroutine code which will be invoked in the child coroutine.
 */
public fun <T> CoroutineLauncher.launch(
    context: CoroutineContext = EmptyCoroutineContext,
    start: CoroutineStart = CoroutineStart.DEFAULT,
    block: suspend CoroutineScope.() -> Unit
): Job {
    val newContext = newCoroutineContext(context)
    val coroutine = if (start.isLazy)
        LazyStandaloneCoroutine(newContext, block) else
        StandaloneCoroutine(newContext, active = true)
    coroutine.start(start, coroutine, block)
    return coroutine
}

// --------------- async ---------------

/**
 * Launches a new *child coroutine* of [CoroutineLauncher] without blocking the current thread
 * and returns a reference to the coroutine as a [Deferred] that can be used to access the result of the coroutine.
 *
 * [block] is the computation of the new coroutine that will run concurrently.
 * The coroutine is considered active until the block and all the child coroutines created in it finish.
 * The result of executing the [block] is available via the returned [Deferred].
 *
 * [context] specifies the additional context elements for the coroutine to combine with
 * the elements already present in the [CoroutineContextProvider.coroutineContext].
 * It is incorrect to pass a [Job] element there, as this breaks structured concurrency.
 *
 * By default, the coroutine is scheduled for execution on its [ContinuationInterceptor].
 * There is no guarantee that it will start immediately: this is decided by the [ContinuationInterceptor].
 * It is possible that the new coroutine will be cancelled before starting, in which case its code will not be executed.
 * The [start] parameter can be used to adjust this behavior. See [CoroutineStart] for details.
 *
 * ## Structured Concurrency
 *
 * ### Coroutine context
 *
 * [async] creates a *child coroutine* of `this` [CoroutineLauncher].
 *
 * See the corresponding subsection in the [launch] documentation for details on how the coroutine context is created.
 * In essence, the elements of [context] are combined with the elements of the [CoroutineContextProvider.coroutineContext],
 * typically overriding them. It is incorrect to pass a [Job] element there, as this breaks structured concurrency.
 *
 * ### Interactions between coroutines
 *
 * The details of structured concurrency are described in the [CoroutineLauncher] interface documentation.
 * Here is a restatement of some main points as they relate to [async]:
 *
 * - The lifecycle of the parent [CoroutineLauncher] cannot end until this coroutine
 *   and all its children complete.
 * - If the parent [CoroutineLauncher] is cancelled, this coroutine is cancelled as well.
 * - If this coroutine fails with a non-[CancellationException] exception
 *   and the parent [CoroutineLauncher] has a non-supervisor [Job] in its context,
 *   the parent [Job] is cancelled with this exception.
 * - If this
 *   coroutine fails with a non-[CancellationException] exception
 *   and the parent [CoroutineLauncher] has a [SupervisorJob] or no job at all
 *   (as is the case with [GlobalScope] or malformed scopes),
 *   the exception cannot be propagated and is handled as the [CoroutineExceptionHandler] documentation describes.
 *
 * @param context additional to [CoroutineContextProvider.coroutineContext] context of the coroutine.
 * @param start coroutine start option. The default value is [CoroutineStart.DEFAULT].
 * @param block the coroutine code which will be invoked in the child coroutine.
 */
public fun <T> CoroutineLauncher.async(
    context: CoroutineContext = EmptyCoroutineContext,
    start: CoroutineStart = CoroutineStart.DEFAULT,
    block: suspend CoroutineScope.() -> T
): Deferred<T> {
    val newContext = newCoroutineContext(context)
    val coroutine = if (start.isLazy)
        LazyStandaloneCoroutine(newContext, block) else
        StandaloneCoroutine(newContext, active = true)
    coroutine.start(start, coroutine, block)
    return coroutine
}

interface CoroutineLauncher : CoroutineContextProvider, CoroutineExceptionHandler {
    fun launch(
        context: CoroutineContext = EmptyCoroutineContext,
        start: CoroutineStart = CoroutineStart.DEFAULT,
        block: suspend CoroutineScope.() -> Unit
    ): Job

    fun <T> async(
        context: CoroutineContext = EmptyCoroutineContext,
        start: CoroutineStart = CoroutineStart.DEFAULT,
        block: suspend CoroutineScope.() -> T
    ): Deferred<T>
}

interface CoroutineContextProvider {
    val coroutineContext: CoroutineContext
}

interface CoroutineExceptionHandler {
    fun handleException(exception: Throwable)
}

class CoroutineScope(
    override val coroutineContext: CoroutineContext,
    private val exceptionHandler: CoroutineExceptionHandler
) : CoroutineLauncher, CoroutineContextProvider by this, CoroutineExceptionHandler by exceptionHandler {
    override fun launch(
        context: CoroutineContext,
        start: CoroutineStart,
        block: suspend CoroutineScope.() -> Unit
    ): Job {
        return launch(context, start, block)
    }

    override fun <T> async(
        context: CoroutineContext,
        start: CoroutineStart,
        block: suspend CoroutineScope.() -> T
    ): Deferred<T> {
        return async(context, start, block)
    }
}