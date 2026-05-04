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
    private lateinit var dispatcherCreator: DispatcherCreator

    @Param
    private lateinit var channelCreator: ChannelCreator

    @Param("0", "1000")
    private var coroutines: Int = 0

    @Param("false", "true")
    private var withSelect: Boolean = false

    @Param("1", "2", "4", "8", "16") // local machine
//    @Param("1", "2", "4", "8", "16", "32", "64", "128") // Server
    private var parallelism: Int = 0

    @Param("50")
    private var workSize: Int = 0

    private lateinit var dispatcher: CoroutineDispatcher
    private lateinit var channel: Channel<Int>

    @InternalCoroutinesApi
    @Setup
    fun setup() {
        dispatcher = dispatcherCreator.create(parallelism)
        channel = channelCreator.create()
    }

    @Benchmark
    fun mcsp() {
        val producers = max(1, parallelism - 1)
        val consumers = 1
        run(producers, consumers)
    }

    @Benchmark
    fun spmc() {
        val producers = 1
        val consumers = max(1, parallelism - 1)
        run(producers, consumers)
    }

    @Benchmark
    fun mpmc() {
        val producers = if (coroutines == 0) (parallelism + 1) / 2 else coroutines / 2
        val consumers = producers
        run(producers, consumers)
    }

    private fun run(producers: Int, consumers: Int) {
        val n = (APPROX_BATCH_SIZE / producers * producers) / consumers * consumers
        val phaser = Phaser(producers + consumers + 1)
        // Run producers
        repeat(producers) {
            GlobalScope.launch(dispatcher) {
                val dummy = if (withSelect) channelCreator.create() else null
                repeat(n / producers) {
                    produce(it, dummy)
                }
                phaser.arrive()
            }
        }
        // Run consumers
        repeat(consumers) {
            GlobalScope.launch(dispatcher) {
                val dummy = if (withSelect) channelCreator.create() else null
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

    private suspend fun consume(dummy: Channel<Int>?) {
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

interface DispatcherCreator {
    fun create(parallelism: Int): CoroutineDispatcher
}

class ForkJoinDispatcherCreator : DispatcherCreator {
    override fun create(parallelism: Int): CoroutineDispatcher {
        return ForkJoinPool(parallelism).asCoroutineDispatcher()
    }
}

class DefaultDispatcherCreator : DispatcherCreator {
    override fun create(parallelism: Int): CoroutineDispatcher {
        return CoroutineScheduler(corePoolSize = parallelism, maxPoolSize = parallelism).asCoroutineDispatcher()
    }
}

interface ChannelCreator {
    fun create(): Channel<Int>
}

class RendezvousChannelCreator : ChannelCreator {
    override fun create(): Channel<Int> {
        return Channel(Channel.RENDEZVOUS)
    }
}

class BufferedChannelCreator(private val capacity: Int) : ChannelCreator {
    override fun create(): Channel<Int> {
        return Channel(capacity)
    }
}

class UnlimitedChannelCreator : ChannelCreator {
    override fun create(): Channel<Int> {
        return Channel(Channel.UNLIMITED)
    }
}

private fun doWork(workSize: Int): Unit = doGeomDistrWork(workSize)

private const val APPROX_BATCH_SIZE = 100_000