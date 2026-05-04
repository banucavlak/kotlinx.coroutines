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
    private var _0_dispatcher: DispatcherCreator = DispatcherCreator.ForkJoin

    @Param
    private var _1_channel: ChannelCreator = ChannelCreator.Rendezvous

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
    private lateinit var producerStrategy: ProducerStrategy
    private lateinit var consumerStrategy: ConsumerStrategy

    @InternalCoroutinesApi
    @Setup
    fun setup() {
        dispatcher = _0_dispatcher.create(_4_parallelism)
        channel = _1_channel.create()
        producerStrategy = if (_3_withSelect) SelectProducerStrategy(channel, _1_channel.create()) else SimpleProducerStrategy(channel)
        consumerStrategy = if (_3_withSelect) SelectConsumerStrategy(channel, _1_channel.create()) else SimpleConsumerStrategy(channel)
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
                repeat(n / producers) {
                    producerStrategy.produce(it)
                }
                phaser.arrive()
            }
        }
        // Run consumers
        repeat(consumers) {
            GlobalScope.launch(dispatcher) {
                repeat(n / consumers) {
                    consumerStrategy.consume()
                }
                phaser.arrive()
            }
        }
        // Wait until work is done
        phaser.arriveAndAwaitAdvance()
    }

    private interface ProducerStrategy {
        suspend fun produce(element: Int)
    }

    private class SimpleProducerStrategy(private val channel: Channel<Int>) : ProducerStrategy {
        override suspend fun produce(element: Int) {
            channel.send(element)
            doWork(_5_workSize)
        }
    }

    private class SelectProducerStrategy(private val channel: Channel<Int>, private val dummy: Channel<Int>) : ProducerStrategy {
        override suspend fun produce(element: Int) {
            select<Unit> {
                channel.onSend(element) {}
                dummy.onReceive {}
            }
            doWork(_5_workSize)
        }
    }

    private interface ConsumerStrategy {
        suspend fun consume()
    }

    private class SimpleConsumerStrategy(private val channel: Channel<Int>) : ConsumerStrategy {
        override suspend fun consume() {
            channel.receive()
            doWork(_5_workSize)
        }
    }

    private class SelectConsumerStrategy(private val channel: Channel<Int>, private val dummy: Channel<Int>) : ConsumerStrategy {
        override suspend fun consume() {
            select<Unit> {
                channel.onReceive {}
                dummy.onReceive {}
            }
            doWork(_5_workSize)
        }
    }
}

interface DispatcherCreator {
    fun create(parallelism: Int): CoroutineDispatcher
}

class ForkJoinDispatcherCreator : DispatcherCreator {
    override fun create(parallelism: Int): CoroutineDispatcher = ForkJoinPool(parallelism).asCoroutineDispatcher()
}

class DefaultDispatcherCreator : DispatcherCreator {
    override fun create(parallelism: Int): CoroutineDispatcher = CoroutineScheduler(corePoolSize = parallelism, maxPoolSize = parallelism).asCoroutineDispatcher()
}

interface ChannelCreator {
    fun create(): Channel<Int>
}

class RendezvousChannelCreator : ChannelCreator {
    override fun create(): Channel<Int> = Channel(Channel.RENDEZVOUS)
}

class BufferedChannelCreator(private val capacity: Int) : ChannelCreator {
    override fun create(): Channel<Int> = Channel(capacity)
}

class UnlimitedChannelCreator : ChannelCreator {
    override fun create(): Channel<Int> = Channel(Channel.UNLIMITED)
}

private fun doWork(workSize: Int): Unit = doGeomDistrWork(workSize)

private const val APPROX_BATCH_SIZE = 100_000