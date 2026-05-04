@file:Suppress("FunctionName", "DEPRECATION", "DEPRECATION_ERROR")

package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.BufferOverflow.*
import kotlinx.coroutines.channels.Channel.Factory.BUFFERED
import kotlinx.coroutines.channels.Channel.Factory.CHANNEL_DEFAULT_CAPACITY
import kotlinx.coroutines.channels.Channel.Factory.CONFLATED
import kotlinx.coroutines.channels.Channel.Factory.UNLIMITED
import kotlinx.coroutines.internal.*
import kotlinx.coroutines.selects.*

/**
 * @suppress obsolete since 1.5.0, WARNING since 1.7.0, ERROR since 1.9.0
 */
@ObsoleteCoroutinesApi
@Deprecated(level = DeprecationLevel.ERROR, message = "BroadcastChannel is deprecated in the favour of SharedFlow and is no longer supported")
public interface BroadcastChannel<E> : SendChannel<E> {
    /**
     * @suppress
     */
    public fun openSubscription(): ReceiveChannel<E>

    /**
     * @suppress
     */
    public fun cancel(cause: CancellationException? = null)

    /**
     * @suppress
     */
    @Deprecated(level = DeprecationLevel.HIDDEN, message = "Binary compatibility only")
    public fun cancel(cause: Throwable? = null): Boolean
}

/**
 * @suppress obsolete since 1.5.0, WARNING since 1.7.0, ERROR since 1.9.0
 */
@ObsoleteCoroutinesApi
@Deprecated(level = DeprecationLevel.ERROR, message = "BroadcastChannel is deprecated in the favour of SharedFlow and StateFlow, and is no longer supported")
public fun <E> BroadcastChannel(capacity: Int): BroadcastChannel<E> =
    when (capacity) {
        0 -> throw IllegalArgumentException("Unsupported 0 capacity for BroadcastChannel")
        UNLIMITED -> throw IllegalArgumentException("Unsupported UNLIMITED capacity for BroadcastChannel")
        CONFLATED -> ConflatedBroadcastChannel()
        BUFFERED -> BroadcastChannelImpl(CHANNEL_DEFAULT_CAPACITY)
        else -> BroadcastChannelImpl(capacity)
    }

/**
 * @suppress obsolete since 1.5.0, WARNING since 1.7.0, ERROR since 1.9.0
 */
@ObsoleteCoroutinesApi
@Deprecated(level = DeprecationLevel.ERROR, message = "ConflatedBroadcastChannel is deprecated in the favour of SharedFlow and is no longer supported")
public class ConflatedBroadcastChannel<E> private constructor(
    private val broadcast: ConflatedBroadcastChannelImpl<E>
) : ConflatedBroadcastChannel<E> by broadcast {
    public constructor(): this(ConflatedBroadcastChannelImpl<E>())
    /**
     * @suppress
     */
    public constructor(value: E) : this() {
        trySend(value)
    }

    /**
     * @suppress
     */
    public val value: E get() = broadcast.value

    /**
     * @suppress
     */
    public val valueOrNull: E? get() = broadcast.valueOrNull
}

public interface ConflatedBroadcastChannel<E> : SendChannel<E> {
    fun openSubscription(): ReceiveChannel<E>
    fun cancel(cause: CancellationException? = null)
    val value: E
    val valueOrNull: E?
}

internal class ConflatedBroadcastChannelImpl<E>(
    private val value: AtomicReference<E?> = AtomicReference(null)
) : ConflatedBroadcastChannel<E> {
    override fun openSubscription(): ReceiveChannel<E> = ConflatedReceiveChannel(value)

    override fun cancel(cause: CancellationException?) {
        // No-op
    }

    override fun send(element: E) {
        value.set(element)
    }

    override fun trySend(element: E): ChannelResult<Unit> {
        value.set(element)
        return ChannelResult.success(Unit)
    }

    override val value: E
        get() = value.get()!!

    override val valueOrNull: E?
        get() = value.get()
}

internal class ConflatedReceiveChannel<E>(
    private val value: AtomicReference<E?>
) : ReceiveChannel<E> {
    override fun receive(): E = value.get()!!

    override fun receiveOrNull(): E? = value.get()

    override fun cancel(cause: CancellationException?) {
        // No-op
    }
}

/**
 * A common implementation for both the broadcast channel with a buffer of fixed [capacity]
 * and the conflated broadcast channel (see [ConflatedBroadcastChannel]).
 *
 * **Note**, that elements that are sent to this channel while there are no
 * [openSubscription] subscribers are immediately lost.
 *
 * This channel is created by `BroadcastChannel(capacity)` factory function invocation.
 */
@Suppress("MULTIPLE_DEFAULTS_INHERITED_FROM_SUPERTYPES_DEPRECATION_WARNING", "MULTIPLE_DEFAULTS_INHERITED_FROM_SUPERTYPES_WHEN_NO_EXPLICIT_OVERRIDE_DEPRECATION_WARNING") // do not remove the MULTIPLE_DEFAULTS suppression: required in K2
internal class BroadcastChannelImpl<E>(
    /**
     * Buffer capacity; [Channel.CONFLATED] when this broadcast is conflated.
     */
    val capacity: Int
) : BufferedChannel<E>(capacity = Channel.RENDEZVOUS, onUndeliveredElement = null), BroadcastChannel<E> {
    init {
        require(capacity >= 1) {
            "BroadcastChannel capacity must be positive, but $capacity was specified"
        }
    }

    // This implementation uses coarse-grained synchronization,
    // as, reputedly, it is the simplest synchronization scheme.
    // All operations are protected by this lock.
    private val lock = ReentrantLock()
    // The list of subscribers; all accesses should be protected by lock.
    // Each change must create a new list instance to avoid `ConcurrentModificationException`.
    private var subscribers: List<BufferedChannel<E>> = emptyList()

    override fun openSubscription(): ReceiveChannel<E> = lock.withLock { // protected by lock
        val s = SubscriberBuffered()
        subscribers += s
        s
    }

    private fun removeSubscriber(s: ReceiveChannel<E>) = lock.withLock { // protected by lock
        subscribers = subscribers.filter { it !== s }
    }

    override suspend fun send(element: E) {
        val subs = lock.withLock { // protected by lock
            subscribers
        }
        subs.forEach {
            it.send(element)
        }
    }

    override fun trySend(element: E): ChannelResult<Unit> = lock.withLock { // protected by lock
        val shouldSuspend = subscribers.any { it.shouldSendSuspend() }
        if (shouldSuspend) return ChannelResult.failure()
        subscribers.forEach { it.trySend(element) }
        return ChannelResult.success(Unit)
    }
}