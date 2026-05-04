class MyEntity(
    private val scope: CoroutineScope? = null,
    private val dispatcher: CoroutineDispatcher = Dispatchers.Main,
    private val exceptionHandler: CoroutineExceptionHandler = CoroutineExceptionHandler { _, e ->
        println("Error in coroutine: $e")
    }
) : AutoCloseable {
    private val internalScope = scope ?: CoroutineScope(SupervisorJob() + dispatcher + exceptionHandler)

    fun doSomethingWhileEntityExists() = internalScope.launch {
        while (true) {
            // do some work
            delay(50.milliseconds)
            println("Doing something")
        }
    }

    override fun close() {
        // cancel all computations related to this entity
        internalScope.cancel()
    }
}

fun main() {
    MyEntity().use { entity ->
        entity.doSomethingWhileEntityExists()
        Thread.sleep(200)
    }
}