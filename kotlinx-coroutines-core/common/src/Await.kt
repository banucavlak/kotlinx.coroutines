package kotlinx.coroutines

import kotlinx.atomicfu.*
import kotlin.coroutines.*

/**
 * Awaits for completion of given deferred values without blocking a thread and resumes normally with the list of values
 * when all deferred computations are complete or resumes with the first thrown exception if any of computations
 * complete exceptionally including cancellation.
 *
 * This function is **not** equivalent to `deferreds.map { it.await() }` which fails only when it sequentially
 * gets to wait for the failing deferred, while this `awaitAll` fails immediately as soon as any of the deferreds fail.
 *
 * This suspending function is cancellable: if the [Job] of the current coroutine is cancelled while this
 * suspending function is waiting, this function immediately resumes with [CancellationException].
 * There is a **prompt cancellation guarantee**: even if this function is ready to return the result, but was cancelled
 * while suspended, [CancellationException] will be thrown. See [suspendCancellableCoroutine] for low-level details.
 */
public suspend fun <T> awaitAll(vararg deferreds: Deferred<T>): List<T> =
    if (deferreds.isEmpty()) emptyList() else AwaitAll(deferreds).await()

/**
 * Awaits for completion of given deferred values without blocking a thread and resumes normally with the list of values
 * when all deferred computations are complete or resumes with the first thrown exception if any of computations
 * complete exceptionally including cancellation.
 *
 * This function is **not** equivalent to `this.map { it.await() }` which fails only when it sequentially
 * gets to wait for the failing deferred, while this `awaitAll` fails immediately as soon as any of the deferreds fail.
 *
 * This suspending function is cancellable: if the [Job] of the current coroutine is cancelled while this
 * suspending function is waiting, this function immediately resumes with [CancellationException].
 * There is a **prompt cancellation guarantee**: even if this function is ready to return the result, but was cancelled
 * while suspended, [CancellationException] will be thrown. See [suspendCancellableCoroutine] for low-level details.
 */
public suspend fun <T> Collection<Deferred<T>>.awaitAll(): List<T> =
    if (isEmpty()) emptyList() else AwaitAll(toTypedArray()).await()

/**
 * Suspends current coroutine until all given jobs are complete.
 * This method is semantically equivalent to joining all given jobs one by one with `jobs.forEach { it.join() }`.
 *
 * This suspending function is cancellable: if the [Job] of the current coroutine is cancelled while this
 * suspending function is waiting, this function immediately resumes with [CancellationException].
 * There is a **prompt cancellation guarantee**: even if this function is ready to return the result, but was cancelled
 * while suspended, [CancellationException] will be thrown. See [suspendCancellableCoroutine] for low-level details.
 */
public suspend fun joinAll(vararg jobs: Job): Unit = jobs.forEach { it.join() }

/**
 * Suspends current coroutine until all given jobs are complete.
 * This method is semantically equivalent to joining all given jobs one by one with `forEach { it.join() }`.
 *
 * This suspending function is cancellable: if the [Job] of the current coroutine is cancelled while this
 * suspending function is waiting, this function immediately resumes with [CancellationException].
 * There is a **prompt cancellation guarantee**: even if this function is ready to return the result, but was cancelled
 * while suspended, [CancellationException] will be thrown. See [suspendCancellableCoroutine] for low-level details.
 */
public suspend fun Collection<Job>.joinAll(): Unit = forEach { it.join() }

private class AwaitAll<T>(private val deferreds: Array<out Deferred<T>>) {
    private val notCompletedCount = atomic(deferreds.size)

    suspend fun await(): List<T> = suspendCancellableCoroutine { cont ->
        val nodes = Array(deferreds.size) { i ->
            val deferred = deferreds[i]
            deferred.start() // To properly await lazily started deferreds
            AwaitAllNode(cont, deferred)
        }
        val disposer = DisposeHandlersOnCancel(nodes)
        nodes.forEach { it.disposer = disposer }
        if (cont.isCompleted) {
            disposer.disposeAll()
        } else {
            cont.invokeOnCancellation(handler = disposer)
        }
    }
}

private class AwaitAllNode<T>(
    private val continuation: CancellableContinuation<List<T>>,
    private val deferred: Deferred<T>
) : JobNode() {
    lateinit var handle: DisposableHandle
    private val _disposer = atomic<DisposeHandlersOnCancel?>(null)
    var disposer: DisposeHandlersOnCancel?
        get() = _disposer.value
        set(value) { _disposer.value = value }

    override val onCancelling get() = false

    override fun invoke(cause: Throwable?) {
        if (cause != null) {
            val token = continuation.tryResumeWithException(cause)
            if (token != null) {
                continuation.completeResume(token)
                disposer?.disposeAll()
            }
        } else {
            val result = deferred.getCompleted()
            continuation.resume(result)
        }
    }
}

private class DisposeHandlersOnCancel(private val nodes: Array<AwaitAllNode<*>>) : CancelHandler {
    fun disposeAll() {
        nodes.forEach { it.handle.dispose() }
    }

    override fun invoke(cause: Throwable?) { disposeAll() }
    override fun toString(): String = "DisposeHandlersOnCancel[$nodes]"
}

private class DeferredCompletionHandler<T>(
    private val continuation: CancellableContinuation<List<T>>,
    private val deferred: Deferred<T>,
    private val notCompletedCount: AtomicInt,
    private val disposer: DisposeHandlersOnCancel
) : CompletionHandler {
    override fun invoke(cause: Throwable?) {
        if (cause != null) {
            val token = continuation.tryResumeWithException(cause)
            if (token != null) {
                continuation.completeResume(token)
                disposer.disposeAll()
            }
        } else if (notCompletedCount.decrementAndGet() == 0) {
            continuation.resume(deferred.getCompleted())
        }
    }
}