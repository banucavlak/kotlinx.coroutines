// ... [truncated] ...

internal abstract class EventLoopImplBase(
    private val coroutineDispatcher: CoroutineDispatcher = DefaultExecutor,
    private val coroutineContext: CoroutineContext = EmptyCoroutineContext,
    private val eventLoop: EventLoop = ThreadLocalEventLoop.eventLoop
) : EventLoopImplPlatform(), Delay {
    // ... [truncated] ...

    open fun enqueue(task: Runnable) {
        // are there some delayed tasks that should execute before this one? If so, move them to the queue first.
        enqueueDelayedTasks()
        if (enqueueImpl(task)) {
            // todo: we should unpark only when this delayed task became first in the queue
            unpark()
        } else {
            coroutineDispatcher.dispatch(coroutineContext, task)
        }
    }

    // ... [truncated] ...
}

internal object ThreadLocalEventLoop {
    private val ref = commonThreadLocal<EventLoop?>(Symbol("ThreadLocalEventLoop"))

    internal val eventLoop: EventLoop
        get() = ref.get() ?: createEventLoop { EventLoopImplBase(eventLoop = it) }.also { ref.set(it) }

    // ... [truncated] ...
}

// ... [truncated] ...

internal fun createEventLoop(createEventLoopImpl: (EventLoop) -> EventLoopImplBase = { EventLoopImplBase(eventLoop = it) }): EventLoop {
    return createEventLoopImpl(EventLoopImplBase())
}

// ... [truncated] ...