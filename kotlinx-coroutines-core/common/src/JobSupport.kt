// Define a sealed class hierarchy for the different states of a job
sealed class JobState {
    abstract fun isActive(): Boolean
    abstract fun isCompleted(): Boolean
    abstract fun isCancelled(): Boolean
}

class EmptyNew : JobState() {
    override fun isActive(): Boolean = false
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = false
}

class EmptyActive : JobState() {
    override fun isActive(): Boolean = true
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = false
}

class Single : JobState() {
    override fun isActive(): Boolean = true
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = false
}

class SinglePlus : JobState() {
    override fun isActive(): Boolean = true
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = false
}

class ListN : JobState() {
    override fun isActive(): Boolean = false
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = false
}

class ListA : JobState() {
    override fun isActive(): Boolean = true
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = false
}

class Completing : JobState() {
    override fun isActive(): Boolean = true
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = false
}

class Cancelling : JobState() {
    override fun isActive(): Boolean = true
    override fun isCompleted(): Boolean = false
    override fun isCancelled(): Boolean = true
}

class Cancelled : JobState() {
    override fun isActive(): Boolean = false
    override fun isCompleted(): Boolean = true
    override fun isCancelled(): Boolean = true
}

class Completed : JobState() {
    override fun isActive(): Boolean = false
    override fun isCompleted(): Boolean = true
    override fun isCancelled(): Boolean = false
}

// Define a state pattern for handling the different states of a job
interface JobStateHandler {
    fun handleState(state: JobState, job: JobSupport)
}

class EmptyNewHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle EmptyNew state
    }
}

class EmptyActiveHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle EmptyActive state
    }
}

class SingleHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle Single state
    }
}

class SinglePlusHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle SinglePlus state
    }
}

class ListNHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle ListN state
    }
}

class ListAHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle ListA state
    }
}

class CompletingHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle Completing state
    }
}

class CancellingHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle Cancelling state
    }
}

class CancelledHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle Cancelled state
    }
}

class CompletedHandler : JobStateHandler {
    override fun handleState(state: JobState, job: JobSupport) {
        // Handle Completed state
    }
}

// Define a strategy pattern for handling the finalizeFinishingState method
interface FinalizeFinishingStateStrategy {
    fun finalizeFinishingState(state: Finishing, proposedUpdate: Any?): Any?
}

class DefaultFinalizeFinishingStateStrategy : FinalizeFinishingStateStrategy {
    override fun finalizeFinishingState(state: Finishing, proposedUpdate: Any?): Any? {
        // Implement the default finalizeFinishingState logic
        val proposedException = (proposedUpdate as? CompletedExceptionally)?.cause
        val wasCancelling: Boolean
        val finalException = synchronized(state) {
            wasCancelling = state.isCancelling
            val exceptions = state.sealLocked(proposedException)
            val finalCause = getFinalRootCause(state, exceptions)
            if (finalCause != null) addSuppressedExceptions(finalCause, exceptions)
            finalCause
        }
        val finalState = when {
            finalException == null -> proposedUpdate
            finalException === proposedException -> proposedUpdate
            else -> CompletedExceptionally(finalException)
        }
        if (finalException != null) {
            val handled = cancelParent(finalException) || handleJobException(finalException)
            if (handled) (finalState as CompletedExceptionally).makeHandled()
        }
        if (!wasCancelling) onCancelling(finalException)
        onCompletionInternal(finalState)
        val casSuccess = _state.compareAndSet(state, finalState.boxIncomplete())
        assert { casSuccess }
        completeStateFinalization(state, finalState)
        return finalState
    }
}

// Refactored JobSupport class
@file:Suppress("DEPRECATION_ERROR")

package kotlinx.coroutines

import kotlinx.atomicfu.*
import kotlinx.coroutines.internal.*
import kotlinx.coroutines.selects.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*
import kotlin.js.*
import kotlin.jvm.*

public open class JobSupport constructor(active: Boolean) : Job, ChildJob, ParentJob {
    final override val key: CoroutineContext.Key<*> get() = Job

    private val _state = atomic<JobState>(if (active) EmptyActive() else EmptyNew())
    private val _parentHandle = atomic<ChildHandle?>(null)
    internal var parentHandle: ChildHandle?
        get() = _parentHandle.value
        set(value) { _parentHandle.value = value }

    override val parent: Job?
        get() = parentHandle?.parent

    // ------------ initialization ------------

    protected fun initParentJob(parent: Job?) {
        assert { parentHandle == null }
        if (parent == null) {
            parentHandle = NonDisposableHandle
            return
        }
        parent.start() // make sure the parent is started
        val handle = parent.attachChild(this)
        parentHandle = handle
        if (isCompleted) {
            handle.dispose()
            parentHandle = NonDisposableHandle // release it just in case, to aid GC
        }
    }

    // ------------ state query ------------
    internal val state: JobState get() = _state.value

    public override val isActive: Boolean get() = state.isActive()
    public final override val isCompleted: Boolean get() = state.isCompleted()
    public final override val isCancelled: Boolean get() = state.isCancelled()

    // ------------ state update ------------

    private fun finalizeFinishingState(state: Finishing, proposedUpdate: Any?): Any? {
        val strategy = DefaultFinalizeFinishingStateStrategy()
        return strategy.finalizeFinishingState(state, proposedUpdate)
    }

    // Register handlers for each state
    private val handlers = mapOf(
        EmptyNew::class.java to EmptyNewHandler(),
        EmptyActive::class.java to EmptyActiveHandler(),
        Single::class.java to SingleHandler(),
        SinglePlus::class.java to SinglePlusHandler(),
        ListN::class.java to ListNHandler(),
        ListA::class.java to ListAHandler(),
        Completing::class.java to CompletingHandler(),
        Cancelling::class.java to CancellingHandler(),
        Cancelled::class.java to CancelledHandler(),
        Completed::class.java to CompletedHandler()
    )

    // Handle state changes using the registered handlers
    fun handleStateChange(state: JobState) {
        val handler = handlers[state::class.java]
        handler?.handleState(state, this)
    }
}