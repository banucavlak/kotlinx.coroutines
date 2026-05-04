// Define a sealed class hierarchy for states
sealed class State {
    abstract fun cancelCompletedResult(takenState: Any?, cause: Throwable)
    abstract fun cancel(cause: Throwable?): Boolean
    abstract fun stateDebugRepresentation(): String
}

// Define concrete state classes
class Active : State() {
    override fun cancelCompletedResult(takenState: Any?, cause: Throwable) {
        error("Not completed")
    }

    override fun cancel(cause: Throwable?): Boolean {
        // Update to final state
        return true
    }

    override fun stateDebugRepresentation(): String {
        return "Active"
    }
}

class CancelledContinuation(private val cause: Throwable?) : State() {
    override fun cancelCompletedResult(takenState: Any?, cause: Throwable) {
        // already completed exception or cancelled, nothing to do
    }

    override fun cancel(cause: Throwable?): Boolean {
        return false // already cancelled
    }

    override fun stateDebugRepresentation(): String {
        return "Cancelled"
    }
}

class CompletedContinuation<T>(private val result: Any, private val cancelled: Boolean) : State() {
    override fun cancelCompletedResult(takenState: Any?, cause: Throwable) {
        // completed normally without marker class, promote to CompletedContinuation in case
        // if invokeOnCancellation if called later
    }

    override fun cancel(cause: Throwable?): Boolean {
        return false // already completed
    }

    override fun stateDebugRepresentation(): String {
        return "Completed"
    }
}

class CompletedExceptionally(private val cause: Throwable) : State() {
    override fun cancelCompletedResult(takenState: Any?, cause: Throwable) {
        // already completed exception or cancelled, nothing to do
    }

    override fun cancel(cause: Throwable?): Boolean {
        return false // already completed
    }

    override fun stateDebugRepresentation(): String {
        return "Completed"
    }
}

// Update CancellableContinuationImpl to use the sealed class hierarchy
@OptIn(InternalForInheritanceCoroutinesApi::class)
@PublishedApi
internal open class CancellableContinuationImpl<in T>(
    final override val delegate: Continuation<T>,
    resumeMode: Int
) : DispatchedTask<T>(resumeMode), CancellableContinuation<T>, CoroutineStackFrame, Waiter {
    // ...

    private val _state = atomic<State>(Active())

    // ...

    public override fun cancelCompletedResult(takenState: Any?, cause: Throwable): Unit {
        _state.value.cancelCompletedResult(takenState, cause)
    }

    public override fun cancel(cause: Throwable?): Boolean {
        return _state.value.cancel(cause)
    }

    private val stateDebugRepresentation get() = _state.value.stateDebugRepresentation()

    // ...
}