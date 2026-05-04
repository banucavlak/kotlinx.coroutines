package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*

public abstract class SimpleChannel(
    private val continuationHandler: ContinuationHandler,
) {
    companion object {
        const val NULL_SURROGATE: Int = -1
    }

    @JvmField
    protected var producer: Continuation<Unit>? = null
    @JvmField
    protected var enqueuedValue: Int = NULL_SURROGATE
    @JvmField
    protected var consumer: Continuation<Int>? = null

    suspend fun send(element: Int) {
        require(element != NULL_SURROGATE)
        if (offer(element)) {
            return
        }

        return suspendSend(element)
    }

    private fun offer(element: Int): Boolean {
        if (consumer == null) {
            return false
        }

        consumer!!.resume(element)
        consumer = null
        return true
    }

    suspend fun receive(): Int {
        // Cached value
        if (enqueuedValue != NULL_SURROGATE) {
            val result = enqueuedValue
            enqueuedValue = NULL_SURROGATE
            producer!!.resume(Unit)
            return result
        }

        return suspendReceive()
    }

    abstract suspend fun suspendReceive(): Int
    abstract suspend fun suspendSend(element: Int)
}

interface ContinuationHandler {
    suspend fun <T> handleContinuation(suspendBlock: suspend (Continuation<T>) -> Any): T
}

class NonCancellableContinuationHandler : ContinuationHandler {
    override suspend fun <T> handleContinuation(suspendBlock: suspend (Continuation<T>) -> Any): T {
        return suspendCoroutineUninterceptedOrReturn { continuation ->
            suspendBlock(continuation)
            COROUTINE_SUSPENDED
        }
    }
}

class CancellableContinuationHandler : ContinuationHandler {
    override suspend fun <T> handleContinuation(suspendBlock: suspend (Continuation<T>) -> Any): T {
        return suspendCancellableCoroutine { continuation ->
            suspendBlock(continuation)
            COROUTINE_SUSPENDED
        }
    }
}

class CancellableReusableContinuationHandler : ContinuationHandler {
    override suspend fun <T> handleContinuation(suspendBlock: suspend (Continuation<T>) -> Any): T {
        return suspendCancellableCoroutineReusable { continuation ->
            suspendBlock(continuation)
            COROUTINE_SUSPENDED
        }
    }
}

class NonCancellableChannel : SimpleChannel(NonCancellableContinuationHandler()) {
    override suspend fun suspendReceive(): Int {
        return continuationHandler.handleContinuation { continuation ->
            consumer = continuation.intercepted()
        }
    }

    override suspend fun suspendSend(element: Int) {
        continuationHandler.handleContinuation { continuation ->
            enqueuedValue = element
            producer = continuation.intercepted()
        }
    }
}

class CancellableChannel : SimpleChannel(CancellableContinuationHandler()) {
    override suspend fun suspendReceive(): Int {
        return continuationHandler.handleContinuation { continuation ->
            consumer = continuation.intercepted()
        }
    }

    override suspend fun suspendSend(element: Int) {
        continuationHandler.handleContinuation { continuation ->
            enqueuedValue = element
            producer = continuation.intercepted()
        }
    }
}

class CancellableReusableChannel : SimpleChannel(CancellableReusableContinuationHandler()) {
    override suspend fun suspendReceive(): Int {
        return continuationHandler.handleContinuation { continuation ->
            consumer = continuation.intercepted()
        }
    }

    override suspend fun suspendSend(element: Int) {
        continuationHandler.handleContinuation { continuation ->
            enqueuedValue = element
            producer = continuation.intercepted()
        }
    }
}