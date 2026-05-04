package kotlinx.coroutines

import kotlinx.atomicfu.*
import kotlinx.coroutines.internal.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*
import kotlin.jvm.*

private const val UNDECIDED = 0
private const val SUSPENDED = 1
private const val RESUMED = 2

private const val DECISION_SHIFT = 29
private const val INDEX_MASK = (1 shl DECISION_SHIFT) - 1
private const val NO_INDEX = INDEX_MASK

private inline val Int.decision get() = this shr DECISION_SHIFT
private inline val Int.index get() = this and INDEX_MASK
@Suppress("NOTHING_TO_INLINE")
private inline fun decisionAndIndex(decision: Int, index: Int) = (decision shl DECISION_SHIFT) + index

@JvmField
internal val RESUME_TOKEN = Symbol("RESUME_TOKEN")

/**
 * @suppress **This is unstable API and it is subject to change.**
 */
@OptIn(InternalForInheritanceCoroutinesApi::class)
@PublishedApi
internal open class CancellableContinuationImpl<in T>(
    final override val delegate: Continuation<T>,
    resumeMode: Int
) : DispatchedTask<T>(resumeMode), CancellableContinuation<T>, CoroutineStackFrame, Waiter {
    private val stateManager = StateManagerImpl(this)
    private val cancellationHandler = CancellationHandlerImpl(this)
    private val handlerInvoker = HandlerInvokerImpl(this)

    init {
        assert { resumeMode != MODE_UNINITIALIZED } // invalid mode for CancellableContinuationImpl
    }

    public override val context: CoroutineContext = delegate.context

    public override val isActive: Boolean get() = stateManager.isActive

    public override val isCompleted: Boolean get() = stateManager.isCompleted

    public override val isCancelled: Boolean get() = stateManager.isCancelled

    public override fun initCancellability() {
        cancellationHandler.initCancellability()
    }

    internal fun resetStateReusable(): Boolean {
        return stateManager.resetStateReusable()
    }

    public override val callerFrame: CoroutineStackFrame?
        get() = delegate as? CoroutineStackFrame

    public override fun getStackTraceElement(): StackTraceElement? = null

    override fun takeState(): Any? = stateManager.takeState()

    override fun cancelCompletedResult(takenState: Any?, cause: Throwable): Unit {
        cancellationHandler.cancelCompletedResult(takenState, cause)
    }

    public override fun cancel(cause: Throwable?): Boolean {
        return cancellationHandler.cancel(cause)
    }

    internal fun parentCancelled(cause: Throwable) {
        cancellationHandler.parentCancelled(cause)
    }

    private fun trySuspend(): Boolean {
        return stateManager.trySuspend()
    }

    private fun tryResume(): Boolean {
        return stateManager.tryResume()
    }

    internal fun getResult(): Any? {
        return handlerInvoker.getResult()
    }
}

internal class StateManagerImpl(private val continuation: CancellableContinuationImpl<*>) {
    private val _decisionAndIndex = atomic(decisionAndIndex(UNDECIDED, NO_INDEX))
    private val _state = atomic<Any?>(Active)

    val isActive: Boolean get() = _state.value is NotCompleted

    val isCompleted: Boolean get() = _state.value !is NotCompleted

    val isCancelled: Boolean get() = _state.value is CancelledContinuation

    fun takeState(): Any? = _state.value

    fun resetStateReusable(): Boolean {
        val state = _state.value
        if (state !is NotCompleted) return false
        _decisionAndIndex.value = decisionAndIndex(UNDECIDED, NO_INDEX)
        _state.value = Active
        return true
    }

    fun trySuspend(): Boolean {
        _decisionAndIndex.loop { cur ->
            when (cur.decision) {
                UNDECIDED -> if (this._decisionAndIndex.compareAndSet(cur, decisionAndIndex(SUSPENDED, cur.index))) return true
                RESUMED -> return false
                else -> error("Already suspended")
            }
        }
    }

    fun tryResume(): Boolean {
        _decisionAndIndex.loop { cur ->
            when (cur.decision) {
                UNDECIDED -> if (this._decisionAndIndex.compareAndSet(cur, decisionAndIndex(RESUMED, cur.index))) return true
                SUSPENDED -> return false
                else -> error("Already resumed")
            }
        }
    }
}

internal class CancellationHandlerImpl(private val continuation: CancellableContinuationImpl<*>) {
    fun initCancellability() {
        val handle = continuation.installParentHandle()
            ?: return // fast path -- don't do anything without parent
        // now check our state _after_ registering, could have completed while we were registering,
        // but only if parent was cancelled. Parent could be in a "cancelling" state for a while,
        // so we are helping it and cleaning the node ourselves
        if (continuation.stateManager.isCompleted) {
            // Can be invoked concurrently in 'parentCancelled', no problems here
            handle.dispose()
            continuation._parentHandle.value = NonDisposableHandle
        }
    }

    fun cancelCompletedResult(takenState: Any?, cause: Throwable): Unit {
        continuation.stateManager._state.loop { state ->
            when (state) {
                is NotCompleted -> error("Not completed")
                is CompletedExceptionally -> return // already completed exception or cancelled, nothing to do
                is CompletedContinuation<*> -> {
                    check(!state.cancelled) { "Must be called at most once" }
                    val update = state.copy(cancelCause = cause)
                    if (continuation.stateManager._state.compareAndSet(state, update)) {
                        state.invokeHandlers(continuation, cause)
                        return // done
                    }
                }
                else -> {
                    // completed normally without marker class, promote to CompletedContinuation in case
                    // if invokeOnCancellation if called later
                    if (continuation.stateManager._state.compareAndSet(state, CompletedContinuation(state, cancelCause = cause))) {
                        return // done
                    }
                }
            }
        }
    }

    fun cancel(cause: Throwable?): Boolean {
        continuation.stateManager._state.loop { state ->
            if (state !is NotCompleted) return false // false if already complete or cancelling
            // Active -- update to final state
            val update = CancelledContinuation(continuation, cause, handled = state is CancelHandler || state is Segment<*>)
            if (!continuation.stateManager._state.compareAndSet(state, update)) return@loop // retry on cas failure
            // Invoke cancel handler if it was present
            when (state) {
                is CancelHandler -> callCancelHandler(state, cause)
                is Segment<*> -> callSegmentOnCancellation(state, cause)
            }
            // Complete state update
            continuation.detachChildIfNonReusable()
            continuation.dispatchResume(continuation.resumeMode) // no need for additional cancellation checks
            return true
        }
    }

    fun parentCancelled(cause: Throwable) {
        if (continuation.isReusable()) {
            val dispatched = continuation.delegate as DispatchedContinuation<*>
            if (dispatched.postponeCancellation(cause)) return
        }
        cancel(cause)
        // Even if cancellation has failed, we should detach child to avoid potential leak
        continuation.detachChildIfNonReusable()
    }

    private inline fun callCancelHandlerSafely(block: () -> Unit) {
        try {
            block()
        } catch (ex: Throwable) {
            // Handler should never fail, if it does -- it is an unhandled exception
            handleCoroutineException(
                continuation.context,
                CompletionHandlerException("Exception in invokeOnCancellation handler for ${continuation}", ex)
            )
        }
    }

    fun callCancelHandler(handler: CancelHandler, cause: Throwable?) =
        callCancelHandlerSafely { handler.invoke(cause) }

    private fun callSegmentOnCancellation(segment: Segment<*>, cause: Throwable?) {
        val index = continuation._decisionAndIndex.value.index
        check(index != NO_INDEX) { "The index for Segment.onCancellation(..) is broken" }
        callCancelHandlerSafely { segment.onCancellation(index, cause, continuation.context) }
    }
}

internal class HandlerInvokerImpl(private val continuation: CancellableContinuationImpl<*>) {
    fun getResult(): Any? {
        val isReusable = continuation.isReusable()
        // trySuspend may fail either if 'block' has resumed/cancelled a continuation,
        // or we got async cancellation from parent.
        if (continuation.trySuspend()) {
            // ...
        }
    }
}