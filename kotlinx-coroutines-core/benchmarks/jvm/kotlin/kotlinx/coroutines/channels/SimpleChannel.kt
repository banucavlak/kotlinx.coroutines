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

public abstract class SimpleSendChannel : SendChannel {
    companion object {
        const val NULL_SURROGATE: Int = -1
    }

    @JvmField
    protected var producer: Continuation<Unit>? = null
    @JvmField
    protected var enqueuedValue: Int = NULL_SURROGATE

    suspend fun send(element: Int) {
        require(element != NULL_SURROGATE)
        if (offer(element)) {
            return
        }

        return suspendSend(element)
    }

    private fun offer(element: Int): Boolean {
        return false
    }

    abstract suspend fun suspendSend(element: Int)
}

public abstract class SimpleReceiveChannel : ReceiveChannel {
    companion object {
        const val NULL_SURROGATE: Int = -1
    }

    @JvmField
    protected var consumer: Continuation<Int>? = null
    @JvmField
    protected var enqueuedValue: Int = NULL_SURROGATE
    @JvmField
    protected var producer: Continuation<Unit>? = null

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
}

public abstract class SimpleChannel : SendChannel, ReceiveChannel by SimpleSendChannelImpl(), SimpleReceiveChannelImpl() {
    companion object {
        const val NULL_SURROGATE: Int = -1
    }

    @JvmField
    protected var producer: Continuation<Unit>? = null
    @JvmField
    protected var enqueuedValue: Int = NULL_SURROGATE
    @JvmField
    protected var consumer: Continuation<Int>? = null

    private inner class SimpleSendChannelImpl : SimpleSendChannel() {
        override suspend fun suspendSend(element: Int) {
            enqueuedValue = element
            producer = this@SimpleChannel.producer
            return suspendCoroutineUninterceptedOrReturn<Unit> {
                this@SimpleChannel.producer = it.intercepted()
                COROUTINE_SUSPENDED
            }
        }
    }

    private inner class SimpleReceiveChannelImpl : SimpleReceiveChannel() {
        override suspend fun suspendReceive(): Int {
            consumer = this@SimpleChannel.consumer
            return suspendCoroutineUninterceptedOrReturn {
                this@SimpleChannel.consumer = it.intercepted()
                COROUTINE_SUSPENDED
            }
        }
    }
}

class NonCancellableChannel : SimpleChannel()

class CancellableChannel : SimpleChannel() {
    private inner class CancellableSendChannelImpl : SimpleSendChannel() {
        override suspend fun suspendSend(element: Int) = suspendCancellableCoroutine<Unit> {
            enqueuedValue = element
            producer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }

    private inner class CancellableReceiveChannelImpl : SimpleReceiveChannel() {
        override suspend fun suspendReceive(): Int = suspendCancellableCoroutine {
            consumer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }

    init {
        (this as SendChannel) = CancellableSendChannelImpl()
        (this as ReceiveChannel) = CancellableReceiveChannelImpl()
    }
}

class CancellableReusableChannel : SimpleChannel() {
    private inner class CancellableReusableSendChannelImpl : SimpleSendChannel() {
        override suspend fun suspendSend(element: Int) = suspendCancellableCoroutineReusable<Unit> {
            enqueuedValue = element
            producer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }

    private inner class CancellableReusableReceiveChannelImpl : SimpleReceiveChannel() {
        override suspend fun suspendReceive(): Int = suspendCancellableCoroutineReusable {
            consumer = it.intercepted()
            COROUTINE_SUSPENDED
        }
    }

    init {
        (this as SendChannel) = CancellableReusableSendChannelImpl()
        (this as ReceiveChannel) = CancellableReusableReceiveChannelImpl()
    }
}