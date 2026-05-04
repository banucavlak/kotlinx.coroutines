// Define a sealed class hierarchy for CoroutineStart
sealed class CoroutineStart {
    abstract fun createCoroutine(
        context: CoroutineContext,
        block: suspend CoroutineScope.() -> Unit
    ): Coroutine

    class Default : CoroutineStart() {
        override fun createCoroutine(
            context: CoroutineContext,
            block: suspend CoroutineScope.() -> Unit
        ): Coroutine {
            return StandaloneCoroutine(context, active = true).apply {
                start(this, block)
            }
        }
    }

    class Lazy : CoroutineStart() {
        override fun createCoroutine(
            context: CoroutineContext,
            block: suspend CoroutineScope.() -> Unit
        ): Coroutine {
            return LazyStandaloneCoroutine(context, block)
        }
    }

    class Undispatched : CoroutineStart() {
        override fun createCoroutine(
            context: CoroutineContext,
            block: suspend CoroutineScope.() -> Unit
        ): Coroutine {
            return UndispatchedCoroutine(context, block)
        }
    }

    class Dispatched : CoroutineStart() {
        override fun createCoroutine(
            context: CoroutineContext,
            block: suspend CoroutineScope.() -> Unit
        ): Coroutine {
            return DispatchedCoroutine(context, block)
        }
    }
}

// Define a factory function for creating coroutines
fun CoroutineScope.createCoroutine(
    context: CoroutineContext,
    start: CoroutineStart,
    block: suspend CoroutineScope.() -> Unit
): Job {
    val newContext = newCoroutineContext(context)
    val coroutine = start.createCoroutine(newContext, block)
    return coroutine
}

// Refactored launch function
public fun CoroutineScope.launch(
    context: CoroutineContext = EmptyCoroutineContext,
    start: CoroutineStart = CoroutineStart.Default(),
    block: suspend CoroutineScope.() -> Unit
): Job {
    return createCoroutine(context, start, block)
}