package kotlinx.coroutines

import kotlinx.atomicfu.*
import kotlinx.coroutines.internal.*
import kotlin.coroutines.*
import kotlin.jvm.*

internal fun <T> Result<T>.toState(): Any? = getOrElse { CompletedExceptionally(it) }

internal fun <T> Result<T>.toState(caller: CancellableContinuation<*>): Any? =
    getOrElse { CompletedExceptionally(recoverStackTrace(it, caller)) }

@Suppress("RESULT_CLASS_IN_RETURN_TYPE", "UNCHECKED_CAST")
internal fun <T> recoverResult(state: Any?, uCont: Continuation<T>): Result<T> =
    (state as? CompletedExceptionally)?.recoverResult(uCont) ?: Result.success(state as T)

/**
 * Class for an internal state of a job that was cancelled (completed exceptionally).
 *
 * @param cause the exceptional completion cause. It's either original exceptional cause
 *        or artificial [CancellationException] if no cause was provided
 */
internal sealed class CompletedExceptionally(
    @JvmField val cause: Throwable,
    handled: Boolean = false
) {
    private val _handled = atomic(handled)
    val handled: Boolean get() = _handled.value
    fun makeHandled(): Boolean = _handled.compareAndSet(false, true)
    abstract fun recoverResult(uCont: Continuation<*>): Result<*>

    override fun toString(): String = "$classSimpleName[$cause]"
}

/**
 * A specific subclass of [CompletedExceptionally] for general exceptional completion.
 *
 * @param cause the exceptional completion cause.
 * @param handled whether the exception was handled.
 */
internal class GeneralExceptionally(
    cause: Throwable,
    handled: Boolean = false
) : CompletedExceptionally(cause, handled) {
    override fun recoverResult(uCont: Continuation<*>): Result<*> =
        Result.failure(recoverStackTrace(cause, uCont))
}

/**
 * A specific subclass of [CompletedExceptionally] for cancelled [CancellableContinuationImpl].
 *
 * @param continuation the continuation that was cancelled.
 * @param cause the exceptional completion cause. If `cause` is null, then a [CancellationException]
 *        if created on first access to [cause] property.
 * @param handled whether the exception was handled.
 */
internal class CancelledContinuation(
    continuation: Continuation<*>,
    cause: Throwable?,
    handled: Boolean
) : CompletedExceptionally(cause ?: CancellationException("Continuation $continuation was cancelled normally"), handled) {
    private val _resumed = atomic(false)
    fun makeResumed(): Boolean = _resumed.compareAndSet(false, true)

    override fun recoverResult(uCont: Continuation<*>): Result<*> =
        Result.failure(recoverStackTrace(cause ?: CancellationException("Continuation $continuation was cancelled normally"), uCont))
}