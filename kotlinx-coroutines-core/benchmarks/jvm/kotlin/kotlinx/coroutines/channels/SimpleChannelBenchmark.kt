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
    private val channelFactory = ChannelFactory()
    private val channelTester = ChannelTester()

    @Benchmark
    fun cancellable() = channelTester.testChannel(channelFactory.createCancellableChannel(), iterations)

    @Benchmark
    fun cancellableReusable() = channelTester.testChannel(channelFactory.createCancellableReusableChannel(), iterations)

    @Benchmark
    fun nonCancellable() = channelTester.testChannel(channelFactory.createNonCancellableChannel(), iterations)
}

class ChannelFactory {
    fun createCancellableChannel(): CancellableChannel {
        return CancellableChannel()
    }

    fun createCancellableReusableChannel(): CancellableReusableChannel {
        return CancellableReusableChannel()
    }

    fun createNonCancellableChannel(): NonCancellableChannel {
        return NonCancellableChannel()
    }
}

class ChannelTester {
    @Volatile
    private var sink: Int = 0

    suspend fun testChannel(channel: Channel<Int>, iterations: Int) = coroutineScope {
        launch {
            repeat(iterations) { channel.send(it) }
        }

        launch {
            repeat(iterations) { sink = channel.receive() }
        }
    }
}