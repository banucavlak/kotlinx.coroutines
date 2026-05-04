// CoroutineManager class to manage coroutines
class CoroutineManager {
    fun createCoroutine(
        coroutineScope: CoroutineScope,
        context: CoroutineContext = EmptyCoroutineContext,
        start: CoroutineStart = CoroutineStart.DEFAULT,
        block: suspend CoroutineScope.() -> Unit
    ): Job {
        val newContext = newCoroutineContext(context)
        val coroutine = if (start.isLazy)
            LazyStandaloneCoroutine(newContext, block) else
            StandaloneCoroutine(newContext, active = true)
        coroutine.start(start, coroutine, block)
        return coroutine
    }
}

// CoroutineContextManager class to manage coroutine contexts
class CoroutineContextManager {
    fun newCoroutineContext(context: CoroutineContext): CoroutineContext {
        // implementation of newCoroutineContext function
        // ...
    }
}

// launch function refactored to use CoroutineManager and CoroutineContextManager
public fun CoroutineScope.launch(
    context: CoroutineContext = EmptyCoroutineContext,
    start: CoroutineStart = CoroutineStart.DEFAULT,
    block: suspend CoroutineScope.() -> Unit
): Job {
    val coroutineContextManager = CoroutineContextManager()
    val newContext = coroutineContextManager.newCoroutineContext(context)
    val coroutineManager = CoroutineManager()
    return coroutineManager.createCoroutine(this, newContext, start, block)
}

// async function refactored to use CoroutineManager and CoroutineContextManager
public fun CoroutineScope.async(
    context: CoroutineContext = EmptyCoroutineContext,
    start: CoroutineStart = CoroutineStart.DEFAULT,
    block: suspend CoroutineScope.() -> Unit
): Deferred<Unit> {
    val coroutineContextManager = CoroutineContextManager()
    val newContext = coroutineContextManager.newCoroutineContext(context)
    val coroutineManager = CoroutineManager()
    val job = coroutineManager.createCoroutine(this, newContext, start, block)
    return DeferredCoroutine(job)
}

// DeferredCoroutine class to handle deferred results
class DeferredCoroutine(private val job: Job) : Deferred<Unit> {
    override suspend fun await(): Unit {
        job.join()
    }
}