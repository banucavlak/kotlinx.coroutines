package kotlinx.coroutines

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.*
import kotlinx.coroutines.scheduling.*
import kotlinx.coroutines.sync.*
import org.openjdk.jmh.annotations.*
import java.util.concurrent.*

@Warmup(iterations = 3, time = 500, timeUnit = TimeUnit.MICROSECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = TimeUnit.MICROSECONDS)
@Fork(value = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
open class SemaphoreBenchmark {
    @Param
    private var dispatcherCreator: SemaphoreBenchDispatcherCreator = SemaphoreBenchDispatcherCreator.DEFAULT

    @Param("0", "1000")
    private var numCoroutines: Int = 0

    @Param("1", "2", "4", "8", "32", "128", "100000")
    private var maxPermits: Int = 0

    @Param("1", "2", "4", "8", "16") // local machine
//    @Param("1", "2", "4", "8", "16", "32", "64", "128") // Server
    private var parallelism: Int = 0

    private lateinit var coroutineManager: CoroutineManager
    private lateinit var semaphoreManager: SemaphoreManager

    @InternalCoroutinesApi
    @Setup
    fun setup() {
        val dispatcher = DispatcherFactory.createDispatcher(dispatcherCreator, parallelism)
        coroutineManager = CoroutineManager(dispatcher, numCoroutines, parallelism)
        semaphoreManager = SemaphoreManager(maxPermits)
    }

    @Benchmark
    fun semaphore() = coroutineManager.runBenchmark { semaphoreManager.semaphore() }

    @Benchmark
    fun channelAsSemaphore() = coroutineManager.runBenchmark { semaphoreManager.channelAsSemaphore() }
}

class CoroutineManager(private val dispatcher: CoroutineDispatcher, private val numCoroutines: Int, private val parallelism: Int) {
    fun runBenchmark(benchmark: suspend () -> Unit) = runBlocking {
        val n = BATCH_SIZE / getNumCoroutines()
        val jobs = ArrayList<Job>(getNumCoroutines())
        repeat(getNumCoroutines()) {
            jobs += GlobalScope.launch {
                repeat(n) {
                    benchmark()
                }
            }
        }
        jobs.forEach { it.join() }
    }

    private fun getNumCoroutines(): Int {
        return if (numCoroutines == 0) parallelism else numCoroutines
    }
}

class SemaphoreManager(private val maxPermits: Int) {
    suspend fun semaphore() {
        val semaphore = Semaphore(maxPermits)
        semaphore.withPermit {
            doGeomDistrWork(WORK_INSIDE)
        }
        doGeomDistrWork(WORK_OUTSIDE)
    }

    suspend fun channelAsSemaphore() {
        val semaphore = Channel<Unit>(maxPermits)
        semaphore.send(Unit) // acquire
        doGeomDistrWork(WORK_INSIDE)
        semaphore.receive() // release
        doGeomDistrWork(WORK_OUTSIDE)
    }
}

object DispatcherFactory {
    fun createDispatcher(dispatcherCreator: SemaphoreBenchDispatcherCreator, parallelism: Int): CoroutineDispatcher {
        return dispatcherCreator.create(parallelism)
    }
}

enum class SemaphoreBenchDispatcherCreator(val create: (parallelism: Int) -> CoroutineDispatcher) {
    FORK_JOIN({ parallelism -> ForkJoinPool(parallelism).asCoroutineDispatcher() }),
    DEFAULT({ parallelism -> CoroutineScheduler(corePoolSize = parallelism, maxPoolSize = parallelism).asCoroutineDispatcher() })
}

private const val WORK_INSIDE = 50
private const val WORK_OUTSIDE = 50
private const val BATCH_SIZE = 100000