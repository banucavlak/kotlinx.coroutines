package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*

// Constants class
object Constants {
    const val NULL_SURROGATE: Int = -1
}

// Coroutine management class
public abstract class CoroutineManager {
    @JvmField
    protected var producer: Continuation<Unit>? = null
    @JvmField
    protected var enqueuedValue: Int = Constants.NULL_SURROGATE
    @JvmField
    protected var consumer: Continuation<Int>? = null

    suspend fun send(element: Int) {
        require(element != Constants.NULL_SURROGATE)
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
        if (enqueuedValue != Constants.NULL_SURROGATE) {
            val result = enqueuedValue
            enqueuedValue = Constants.NULL_SURROGATE
            producer!!.resume(Unit)
            return result
        }

        return suspendReceive()
    }

    abstract suspend fun suspendReceive(): Int
    abstract suspend fun suspendSend(element: Int)
}

// Business logic class
public abstract class SimpleChannel {
    protected val coroutineManager: CoroutineManager

    constructor(coroutineManager: CoroutineManager) {
        this.coroutineManager = coroutineManager
    }

    suspend fun send(element: Int) = coroutineManager.send(element)
    suspend fun receive(): Int = coroutineManager.receive()
}

class NonCancellableChannel : SimpleChannel(NonCancellableCoroutineManager()) {
}

class CancellableChannel : SimpleChannel(CancellableCoroutineManager()) {
}

class CancellableReusableChannel : SimpleChannel(CancellableReusableCoroutineManager()) {
}

class NonCancellableCoroutineManager : CoroutineManager() {
    override suspend fun suspendReceive(): Int = suspendCoroutineUninterceptedOrReturn {
        consumer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override suspend fun suspendSend(element: Int) = suspendCoroutineUninterceptedOrReturn<Unit> {
        enqueuedValue = element
        producer = it.intercepted()
        COROUTINE_SUSPENDED
    }
}

class CancellableCoroutineManager : CoroutineManager() {
    override suspend fun suspendReceive(): Int = suspendCancellableCoroutine {
        consumer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override suspend fun suspendSend(element: Int) = suspendCancellableCoroutine<Unit> {
        enqueuedValue = element
        producer = it.intercepted()
        COROUTINE_SUSPENDED
    }
}

class CancellableReusableCoroutineManager : CoroutineManager() {
    override suspend fun suspendReceive(): Int = suspendCancellableCoroutineReusable {
        consumer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override suspend fun suspendSend(element: Int) = suspendCancellableCoroutineReusable<Unit> {
        enqueuedValue = element
        producer = it.intercepted()
        COROUTINE_SUSPENDED
    }
}