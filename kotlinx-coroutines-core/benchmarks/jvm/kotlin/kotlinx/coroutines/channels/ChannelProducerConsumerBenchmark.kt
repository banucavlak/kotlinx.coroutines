package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.scheduling.*
import kotlinx.coroutines.selects.select
import org.openjdk.jmh.annotations.*
import java.lang.Integer.max
import java.util.concurrent.ForkJoinPool
import java.util.concurrent.Phaser
import java.util.concurrent.TimeUnit

/**
 * Benchmark to measure channel algorithm performance in terms of average time per `send-receive` pair;
 * actually, it measures the time for a batch of such operations separated into the specified number of consumers/producers.
 * It uses different channels (rendezvous, buffered, unlimited; see [ChannelFactory]) and different dispatchers
 * (see [DispatcherFactory]). If the [_3_withSelect] property is set, it invokes `send` and
 * `receive` via [select], waiting on a local dummy channel simultaneously, simulating a "cancellation" channel.
 *
 * Please, be patient, this benchmark takes quite a lot of time to complete.
 */
@Warmup(iterations = 3, time = 500, timeUnit = TimeUnit.MICROSECONDS)
@Measurement(iterations = 20, time = 500, timeUnit = TimeUnit.MICROSECONDS)
@Fork(value = 1)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
open class ChannelProducerConsumerBenchmark {
    @Param
    private var _0_dispatcher: DispatcherType = DispatcherType.FORK_JOIN

    @Param
    private var _1_channel: ChannelType = ChannelType.RENDEZVOUS

    @Param("0", "1000")
    private var _2_coroutines: Int = 0

    @Param("false", "true")
    private var _3_withSelect: Boolean = false

    @Param("1", "2", "4", "8", "16") // local machine
//    @Param("1", "2", "4", "8", "16", "32", "64", "128") // Server
    private var _4_parallelism: Int = 0

    @Param("50")
    private var _5_workSize: Int = 0

    private lateinit var dispatcher: CoroutineDispatcher
    private lateinit var channel: Channel<Int>

    private val benchmarkSetup = BenchmarkSetup()
    private val channelFactory = ChannelFactory()
    private val dispatcherFactory = DispatcherFactory()

    @InternalCoroutinesApi
    @Setup
    fun setup() {
        benchmarkSetup.setup(this)
    }

    @Benchmark
    fun mcsp() {
        if (_2_coroutines != 0) return
        val producers = max(1, _4_parallelism - 1)
        val consumers = 1
        run(producers, consumers)
    }

    @Benchmark
    fun spmc() {
        if (_2_coroutines != 0) return
        val producers = 1
        val consumers = max(1, _4_parallelism - 1)
        run(producers, consumers)
    }

    @Benchmark
    fun mpmc() {
        val producers = if (_2_coroutines == 0) (_4_parallelism + 1) / 2 else _2_coroutines / 2
        val consumers = producers
        run(producers, consumers)
    }

    private fun run(producers: Int, consumers: Int) {
        val n = (APPROX_BATCH_SIZE / producers * producers) / consumers * consumers
        val phaser = Phaser(producers + consumers + 1)
        // Run producers
        repeat(producers) {
            GlobalScope.launch(dispatcher) {
                val dummy = if (_3_withSelect) channelFactory.create(_1_channel) else null
                repeat(n / producers) {
                    produce(it, dummy)
                }
                phaser.arrive()
            }
        }
        // Run consumers
        repeat(consumers) {
            GlobalScope.launch(dispatcher) {
                val dummy = if (_3_withSelect) channelFactory.create(_1_channel) else null
                repeat(n / consumers) {
                    consume(dummy)
                }
                phaser.arrive()
            }
        }
        // Wait until work is done
        phaser.arriveAndAwaitAdvance()
    }

    private suspend fun produce(element: Int, dummy: Channel<Int>?) {
        if (_3_withSelect) {
            select<Unit> {
                channel.onSend(element) {}
                dummy!!.onReceive {}
            }
        } else {
            channel.send(element)
        }
        doWork(_5_workSize)
    }

    private suspend fun consume(dummy: Channel<Int>?) {
        if (_3_withSelect) {
            select<Unit> {
                channel.onReceive {}
                dummy!!.onReceive {}
            }
        } else {
            channel.receive()
        }
        doWork(_5_workSize)
    }
}

enum class DispatcherType {
    FORK_JOIN, DEFAULT
}

enum class ChannelType {
    RENDEZVOUS, BUFFERED_16, BUFFERED_64, BUFFERED_UNLIMITED
}

class BenchmarkSetup {
    fun setup(benchmark: ChannelProducerConsumerBenchmark) {
        benchmark.dispatcher = DispatcherFactory().create(benchmark._0_dispatcher, benchmark._4_parallelism)
        benchmark.channel = ChannelFactory().create(benchmark._1_channel)
    }
}

class ChannelFactory {
    fun create(channelType: ChannelType): Channel<Int> {
        return when (channelType) {
            ChannelType.RENDEZVOUS -> Channel(Channel.RENDEZVOUS)
            ChannelType.BUFFERED_16 -> Channel(16)
            ChannelType.BUFFERED_64 -> Channel(64)
            ChannelType.BUFFERED_UNLIMITED -> Channel(Channel.UNLIMITED)
        }
    }
}

class DispatcherFactory {
    fun create(dispatcherType: DispatcherType, parallelism: Int): CoroutineDispatcher {
        return when (dispatcherType) {
            DispatcherType.FORK_JOIN -> ForkJoinPool(parallelism).asCoroutineDispatcher()
            DispatcherType.DEFAULT -> CoroutineScheduler(corePoolSize = parallelism, maxPoolSize = parallelism).asCoroutineDispatcher()
        }
    }
}

private fun doWork(workSize: Int): Unit = doGeomDistrWork(workSize)

private const val APPROX_BATCH_SIZE = 100_000