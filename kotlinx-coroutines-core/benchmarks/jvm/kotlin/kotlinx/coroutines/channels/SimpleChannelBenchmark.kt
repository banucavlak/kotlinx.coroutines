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

    private val channelOperations = ChannelOperations()

    @Benchmark
    fun cancellable() = channelOperations.benchmark(CancellableChannel(), iterations)

    @Benchmark
    fun cancellableReusable() = channelOperations.benchmark(CancellableReusableChannel(), iterations)

    @Benchmark
    fun nonCancellable() = channelOperations.benchmark(NonCancellableChannel(), iterations)
}

class ChannelOperations {
    suspend fun benchmark(channel: Channel<Int>, iterations: Int) = coroutineScope {
        launch {
            repeat(iterations) { channel.send(it) }
        }

        launch {
            repeat(iterations) {
                SimpleChannelBenchmark@sink = channel.receive()
            }
        }
    }
}