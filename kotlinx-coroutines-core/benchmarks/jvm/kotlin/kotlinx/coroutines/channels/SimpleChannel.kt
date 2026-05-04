package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*

// Define an interface for channels that support sending and receiving
public interface Channel {
    suspend fun send(element: Int)
    suspend fun receive(): Int
}

// Define an interface for cancellable channels
public interface CancellableChannel : Channel {
    override suspend fun send(element: Int)
    override suspend fun receive(): Int
}

// Define an interface for reusable channels
public interface ReusableChannel : Channel {
    override suspend fun send(element: Int)
    override suspend fun receive(): Int
}

// Define an interface for cancellable and reusable channels
public interface CancellableReusableChannel : CancellableChannel, ReusableChannel {
    override suspend fun send(element: Int)
    override suspend fun receive(): Int
}

// Define a base class for simple channels
public abstract class SimpleChannelImpl : Channel {
    companion object {
        const val NULL_SURROGATE: Int = -1
    }

    @JvmField
    protected var producer: Continuation<Unit>? = null
    @JvmField
    protected var enqueuedValue: Int = NULL_SURROGATE
    @JvmField
    protected var consumer: Continuation<Int>? = null

    override suspend fun send(element: Int) {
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

    abstract suspend fun suspendReceive(): Int
    abstract suspend fun suspendSend(element: Int)
}

// Define a class for non-cancellable channels
class NonCancellableChannel : SimpleChannelImpl() {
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

// Define a class for cancellable channels
class CancellableChannelImpl : SimpleChannelImpl(), CancellableChannel {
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

// Define a class for cancellable and reusable channels
class CancellableReusableChannelImpl : SimpleChannelImpl(), CancellableReusableChannel {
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