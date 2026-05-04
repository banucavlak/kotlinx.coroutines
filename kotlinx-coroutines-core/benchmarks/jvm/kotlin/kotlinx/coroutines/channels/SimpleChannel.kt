package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlin.coroutines.*
import kotlin.coroutines.intrinsics.*

public object Constants {
    const val NULL_SURROGATE: Int = -1
}

public abstract class Channel {
    @JvmField
    protected var enqueuedValue: Int = Constants.NULL_SURROGATE

    abstract suspend fun receive(): Int
    abstract suspend fun send(element: Int)
}

public abstract class CoroutineManager {
    @JvmField
    protected var producer: Continuation<Unit>? = null
    @JvmField
    protected var consumer: Continuation<Int>? = null

    abstract suspend fun suspendReceive(): Int
    abstract suspend fun suspendSend(element: Int)
}

public class SimpleChannel(private val coroutineManager: CoroutineManager) : Channel() {
    override suspend fun send(element: Int) {
        require(element != Constants.NULL_SURROGATE)
        if (offer(element)) {
            return
        }

        return coroutineManager.suspendSend(element)
    }

    private fun offer(element: Int): Boolean {
        if (coroutineManager.consumer == null) {
            return false
        }

        coroutineManager.consumer!!.resume(element)
        coroutineManager.consumer = null
        return true
    }

    override suspend fun receive(): Int {
        // Cached value
        if (enqueuedValue != Constants.NULL_SURROGATE) {
            val result = enqueuedValue
            enqueuedValue = Constants.NULL_SURROGATE
            coroutineManager.producer!!.resume(Unit)
            return result
        }

        return coroutineManager.suspendReceive()
    }
}

class NonCancellableCoroutineManager : CoroutineManager() {
    override suspend fun suspendReceive(): Int = suspendCoroutineUninterceptedOrReturn {
        consumer = it.intercepted()
        COROUTINE_SUSPENDED
    }

    override suspend fun suspendSend(element: Int) = suspendCoroutineUninterceptedOrReturn<Unit> {
        (this@NonCancellableCoroutineManager as SimpleChannel).enqueuedValue = element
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
        (this@CancellableCoroutineManager as SimpleChannel).enqueuedValue = element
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
        (this@CancellableReusableCoroutineManager as SimpleChannel).enqueuedValue = element
        producer = it.intercepted()
        COROUTINE_SUSPENDED
    }
}

fun createNonCancellableChannel(): Channel {
    return SimpleChannel(NonCancellableCoroutineManager())
}

fun createCancellableChannel(): Channel {
    return SimpleChannel(CancellableCoroutineManager())
}

fun createCancellableReusableChannel(): Channel {
    return SimpleChannel(CancellableReusableCoroutineManager())
}