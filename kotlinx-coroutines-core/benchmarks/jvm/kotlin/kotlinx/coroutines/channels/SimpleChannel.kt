package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*

public interface SendChannel {
    suspend fun send(element: Int)
}

public interface ReceiveChannel {
    suspend fun receive(): Int
}

public abstract class AbstractSendChannel : SendChannel {
    @JvmField
    protected var producer: Continuation<Unit>? = null
    @JvmField
    protected var enqueuedValue: Int = NULL_SURROGATE

    companion object {
        const val NULL_SURROGATE: Int = -1
    }

    override suspend fun send(element: Int) {
        require(element != NULL_SURROGATE)
        if (offer(element)) {
            return
        }

        return suspendSend(element)
    }

    protected fun offer(element: Int): Boolean {
        // This method should be overridden in the concrete implementation
        throw UnsupportedOperationException("offer is not supported")
    }

    abstract suspend fun suspendSend(element: Int)
}

public abstract class AbstractReceiveChannel : ReceiveChannel {
    @JvmField
    protected var consumer: Continuation<Int>? = null

    companion object {
        const val NULL_SURROGATE: Int = -1
    }

    override suspend fun receive(): Int {
        // Cached value
        if (enqueuedValue != NULL_SURROGATE) {
            val result = enqueuedValue
            enqueuedValue = NULL_SURROGATE
            producer!!.resume(Unit)
            return result
        }

        return suspendReceive()
    }

    protected var enqueuedValue: Int = NULL_SURROGATE
    protected var producer: Continuation<Unit>? = null

    abstract suspend fun suspendReceive(): Int
}

class NonCancellableChannel : AbstractSendChannel(), AbstractReceiveChannel() {
    override suspend fun suspendReceive(): Int = suspendCoroutineUninterceptedOrReturn {
        consumer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override suspend fun suspendSend(element: Int) = suspendCoroutineUninterceptedOrReturn<Unit> {
        enqueuedValue = element
        producer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override fun offer(element: Int): Boolean {
        if (consumer == null) {
            return false
        }

        consumer!!.resume(element)
        consumer = null
        return true
    }
}

class CancellableChannel : AbstractSendChannel(), AbstractReceiveChannel() {
    override suspend fun suspendReceive(): Int = suspendCancellableCoroutine {
        consumer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override suspend fun suspendSend(element: Int) = suspendCancellableCoroutine<Unit> {
        enqueuedValue = element
        producer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override fun offer(element: Int): Boolean {
        if (consumer == null) {
            return false
        }

        consumer!!.resume(element)
        consumer = null
        return true
    }
}

class CancellableReusableChannel : AbstractSendChannel(), AbstractReceiveChannel() {
    override suspend fun suspendReceive(): Int = suspendCancellableCoroutineReusable {
        consumer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override suspend fun suspendSend(element: Int) = suspendCancellableCoroutineReusable<Unit> {
        enqueuedValue = element
        producer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override fun offer(element: Int): Boolean {
        if (consumer == null) {
            return false
        }

        consumer!!.resume(element)
        consumer = null
        return true
    }
}