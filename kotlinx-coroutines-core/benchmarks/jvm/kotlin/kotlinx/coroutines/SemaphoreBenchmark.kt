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
    private var dispatcherCreator: DispatcherFactory = DispatcherFactory.DEFAULT

    @Param("0", "1000")
    private var coroutines: Int = 0

    @Param("1", "2", "4", "8", "32", "128", "100000")
    private var maxPermits: Int = 0

    @Param("1", "2", "4", "8", "16") // local machine
//    @Param("1", "2", "4", "8", "16", "32", "64", "128") // Server
    private var parallelism: Int = 0

    private lateinit var dispatcher: CoroutineDispatcher
    private var numCoroutines = 0

    @InternalCoroutinesApi
    @Setup
    fun setup() {
        dispatcher = dispatcherCreator.create(parallelism)
        numCoroutines = if (coroutines == 0) parallelism else coroutines
    }

    @Benchmark
    fun semaphore() = runBlocking {
        val semaphoreTest = SemaphoreTest(numCoroutines, maxPermits)
        semaphoreTest.runSemaphoreTest(dispatcher)
    }

    @Benchmark
    fun channelAsSemaphore() = runBlocking {
        val channelTest = ChannelTest(numCoroutines, maxPermits)
        channelTest.runChannelTest(dispatcher)
    }
}

class SemaphoreTest(private val numCoroutines: Int, private val maxPermits: Int) {
    fun runSemaphoreTest(dispatcher: CoroutineDispatcher) = runBlocking {
        val n = BATCH_SIZE / numCoroutines
        val semaphore = Semaphore(maxPermits)
        val jobs = ArrayList<Job>(numCoroutines)
        repeat(numCoroutines) {
            jobs += GlobalScope.launch {
                repeat(n) {
                    semaphore.withPermit {
                        doGeomDistrWork(WORK_INSIDE)
                    }
                    doGeomDistrWork(WORK_OUTSIDE)
                }
            }
        }
        jobs.forEach { it.join() }
    }
}

class ChannelTest(private val numCoroutines: Int, private val maxPermits: Int) {
    fun runChannelTest(dispatcher: CoroutineDispatcher) = runBlocking {
        val n = BATCH_SIZE / numCoroutines
        val semaphore = Channel<Unit>(maxPermits)
        val jobs = ArrayList<Job>(numCoroutines)
        repeat(numCoroutines) {
            jobs += GlobalScope.launch {
                repeat(n) {
                    semaphore.send(Unit) // acquire
                    doGeomDistrWork(WORK_INSIDE)
                    semaphore.receive() // release
                    doGeomDistrWork(WORK_OUTSIDE)
                }
            }
        }
        jobs.forEach { it.join() }
    }
}

enum class DispatcherType {
    FORK_JOIN, DEFAULT
}

object DispatcherFactory {
    val DEFAULT: DispatcherFactory = DispatcherFactory(DispatcherType.DEFAULT)
    val FORK_JOIN: DispatcherFactory = DispatcherFactory(DispatcherType.FORK_JOIN)

    private val dispatcherCreators = mapOf(
        DispatcherType.FORK_JOIN to { parallelism: Int -> ForkJoinPool(parallelism).asCoroutineDispatcher() },
        DispatcherType.DEFAULT to { parallelism: Int -> CoroutineScheduler(corePoolSize = parallelism, maxPoolSize = parallelism).asCoroutineDispatcher() }
    )

    private val type: DispatcherType

    constructor(type: DispatcherType) {
        this.type = type
    }

    fun create(parallelism: Int): CoroutineDispatcher {
        return dispatcherCreators[type]!!(parallelism)
    }
}

private const val WORK_INSIDE = 50
private const val WORK_OUTSIDE = 50
private const val BATCH_SIZE = 100000