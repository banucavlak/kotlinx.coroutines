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
open class SimpleChannelBenchmark(
    private val channelFactory: (suspend () -> Channel<Int>) = { CancellableChannel() },
    private val reusableChannelFactory: (suspend () -> Channel<Int>) = { CancellableReusableChannel() },
    private val nonCancellableChannelFactory: (suspend () -> Channel<Int>) = { NonCancellableChannel() }
) {

    private val iterations = 10_000

    @Volatile
    private var sink: Int = 0

    @Benchmark
    fun cancellable() = runBlocking {
        val ch = channelFactory()
        launch {
            repeat(iterations) { ch.send(it) }
        }

        launch {
            repeat(iterations) { sink = ch.receive() }
        }
    }

    @Benchmark
    fun cancellableReusable() = runBlocking {
        val ch = reusableChannelFactory()
        launch {
            repeat(iterations) { ch.send(it) }
        }

        launch {
            repeat(iterations) { sink = ch.receive() }
        }
    }

    @Benchmark
    fun nonCancellable() = runBlocking {
        val ch = nonCancellableChannelFactory()
        launch {
            repeat(iterations) { ch.send(it) }
        }

        launch {
            repeat(iterations) {
                sink = ch.receive()
            }
        }
    }
}