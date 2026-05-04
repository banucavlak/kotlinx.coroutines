package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*

public abstract class SimpleChannel(
    private val dispatcher: CoroutineDispatcher = Dispatchers.Default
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

class NonCancellableChannel(
    private val dispatcher: CoroutineDispatcher = Dispatchers.Default
) : SimpleChannel(dispatcher) {
    override suspend fun suspendReceive(): Int = withContext(dispatcher) {
        suspendCoroutineUninterceptedOrReturn {
            consumer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }

    override suspend fun suspendSend(element: Int) = withContext(dispatcher) {
        suspendCoroutineUninterceptedOrReturn<Unit> {
            enqueuedValue = element
            producer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }
}

class CancellableChannel(
    private val dispatcher: CoroutineDispatcher = Dispatchers.Default
) : SimpleChannel(dispatcher) {
    override suspend fun suspendReceive(): Int = withContext(dispatcher) {
        suspendCancellableCoroutine {
            consumer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }

    override suspend fun suspendSend(element: Int) = withContext(dispatcher) {
        suspendCancellableCoroutine<Unit> {
            enqueuedValue = element
            producer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }
}

class CancellableReusableChannel(
    private val dispatcher: CoroutineDispatcher = Dispatchers.Default
) : SimpleChannel(dispatcher) {
    override suspend fun suspendReceive(): Int = withContext(dispatcher) {
        suspendCancellableCoroutineReusable {
            consumer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }

    override suspend fun suspendSend(element: Int) = withContext(dispatcher) {
        suspendCancellableCoroutineReusable<Unit> {
            enqueuedValue = element
            producer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }
}