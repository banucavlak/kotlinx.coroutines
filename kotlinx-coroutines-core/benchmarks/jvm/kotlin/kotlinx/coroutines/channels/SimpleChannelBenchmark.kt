package kotlinx.coroutines.channels

import kotlinx.coroutines.*
import org.openjdk.jmh.annotations.*
import java.util.concurrent.*

@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
open class SimpleChannelBenchmark {

    private val iterations = 10_000

    @Volatile
    private var sink: Int = 0

    private val channelFactory = ChannelFactory()

    @Benchmark
    fun cancellable() = runBlocking {
        val ch = channelFactory.createCancellableChannel()
        launchChannels(ch)
    }

    @Benchmark
    fun cancellableReusable() = runBlocking {
        val ch = channelFactory.createCancellableReusableChannel()
        launchChannels(ch)
    }

    @Benchmark
    fun nonCancellable() = runBlocking {
        val ch = channelFactory.createNonCancellableChannel()
        launchChannels(ch)
    }

    private fun launchChannels(ch: Channel<Int>) = runBlocking {
        launch {
            repeat(iterations) { ch.send(it) }
        }

        launch {
            repeat(iterations) { sink = ch.receive() }
        }
    }
}

class ChannelFactory {
    fun createCancellableChannel(): Channel<Int> = CancellableChannel()
    fun createCancellableReusableChannel(): Channel<Int> = CancellableReusableChannel()
    fun createNonCancellableChannel(): Channel<Int> = NonCancellableChannel()
}