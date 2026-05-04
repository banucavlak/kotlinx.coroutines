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
 * It uses different channels (rendezvous, buffered, unlimited; see [ChannelCreator]) and different dispatchers
 * (see [DispatcherCreator]). If the [_3_withSelect] property is set, it invokes `send` and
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
    private var _0_dispatcher: DispatcherCreator = DispatcherCreator.DEFAULT

    @Param
    private var _1_channel: ChannelCreator = ChannelCreator.RENDEZVOUS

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

    @InternalCoroutinesApi
    @Setup
    fun setup() {
        dispatcher = _0_dispatcher.create(_4_parallelism)
        channel = _1_channel.create()
    }

    @Benchmark
    fun mcsp() {
        if (_2_coroutines != 0) return
        val producers = max(1, _4_parallelism - 1)
        val consumers = 1
        runBenchmark(producers, consumers)
    }

    @Benchmark
    fun spmc() {
        if (_2_coroutines != 0) return
        val producers = 1
        val consumers = max(1, _4_parallelism - 1)
        runBenchmark(producers, consumers)
    }

    @Benchmark
    fun mpmc() {
        val producers = if (_2_coroutines == 0) (_4_parallelism + 1) / 2 else _2_coroutines / 2
        val consumers = producers
        runBenchmark(producers, consumers)
    }

    private fun runBenchmark(producers: Int, consumers: Int) {
        val benchmarkRunner = BenchmarkRunner(
            dispatcher,
            channel,
            producers,
            consumers,
            _3_withSelect,
            _5_workSize
        )
        benchmarkRunner.run()
    }
}

class BenchmarkRunner(
    private val dispatcher: CoroutineDispatcher,
    private val channel: Channel<Int>,
    private val producers: Int,
    private val consumers: Int,
    private val withSelect: Boolean,
    private val workSize: Int
) {
    private val n = (APPROX_BATCH_SIZE / producers * producers) / consumers * consumers
    private val phaser = Phaser(producers + consumers + 1)

    fun run() {
        // Run producers
        repeat(producers) {
            GlobalScope.launch(dispatcher) {
                val producer = Producer(channel, withSelect, workSize)
                repeat(n / producers) {
                    producer.produce(it)
                }
                phaser.arrive()
            }
        }
        // Run consumers
        repeat(consumers) {
            GlobalScope.launch(dispatcher) {
                val consumer = Consumer(channel, withSelect, workSize)
                repeat(n / consumers) {
                    consumer.consume()
                }
                phaser.arrive()
            }
        }
        // Wait until work is done
        phaser.arriveAndAwaitAdvance()
    }
}

class Producer(
    private val channel: Channel<Int>,
    private val withSelect: Boolean,
    private val workSize: Int
) {
    private val dummy = if (withSelect) ChannelCreator.RENDEZVOUS.create() else null

    suspend fun produce(element: Int) {
        if (withSelect) {
            select<Unit> {
                channel.onSend(element) {}
                dummy!!.onReceive {}
            }
        } else {
            channel.send(element)
        }
        doWork(workSize)
    }
}

class Consumer(
    private val channel: Channel<Int>,
    private val withSelect: Boolean,
    private val workSize: Int
) {
    private val dummy = if (withSelect) ChannelCreator.RENDEZVOUS.create() else null

    suspend fun consume() {
        if (withSelect) {
            select<Unit> {
                channel.onReceive {}
                dummy!!.onReceive {}
            }
        } else {
            channel.receive()
        }
        doWork(workSize)
    }
}

interface Dispatcher {
    fun create(parallelism: Int): CoroutineDispatcher
}

class ForkJoinDispatcher : Dispatcher {
    override fun create(parallelism: Int): CoroutineDispatcher {
        return ForkJoinPool(parallelism).asCoroutineDispatcher()
    }
}

class DefaultDispatcher : Dispatcher {
    override fun create(parallelism: Int): CoroutineDispatcher {
        return CoroutineScheduler(corePoolSize = parallelism, maxPoolSize = parallelism).asCoroutineDispatcher()
    }
}

enum class DispatcherCreator {
    FORK_JOIN, DEFAULT
}

class DispatcherFactory {
    fun createDispatcher(dispatcherCreator: DispatcherCreator, parallelism: Int): CoroutineDispatcher {
        return when (dispatcherCreator) {
            DispatcherCreator.FORK_JOIN -> ForkJoinDispatcher().create(parallelism)
            DispatcherCreator.DEFAULT -> DefaultDispatcher().create(parallelism)
        }
    }
}

interface ChannelFactory {
    fun create(): Channel<Int>
}

class RendezvousChannelFactory : ChannelFactory {
    override fun create(): Channel<Int> = Channel(Channel.RENDEZVOUS)
}

class BufferedChannelFactory(private val capacity: Int) : ChannelFactory {
    override fun create(): Channel<Int> = Channel(capacity)
}

class UnlimitedChannelFactory : ChannelFactory {
    override fun create(): Channel<Int> = Channel(Channel.UNLIMITED)
}

enum class ChannelCreator {
    RENDEZVOUS, BUFFERED_16, BUFFERED_64, BUFFERED_UNLIMITED
}

class ChannelFactoryImpl {
    fun createChannel(channelCreator: ChannelCreator): Channel<Int> {
        return when (channelCreator) {
            ChannelCreator.RENDEZVOUS -> RendezvousChannelFactory().create()
            ChannelCreator.BUFFERED_16 -> BufferedChannelFactory(16).create()
            ChannelCreator.BUFFERED_64 -> BufferedChannelFactory(64).create()
            ChannelCreator.BUFFERED_UNLIMITED -> UnlimitedChannelFactory().create()
        }
    }
}

private fun doWork(workSize: Int): Unit = doGeomDistrWork(workSize)

private const val APPROX_BATCH_SIZE = 100_000