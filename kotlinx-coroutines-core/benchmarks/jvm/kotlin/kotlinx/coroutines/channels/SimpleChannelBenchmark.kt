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

    private interface Channel {
        suspend fun send(value: Int)
        suspend fun receive(): Int
    }

    private class CancellableChannel : Channel {
        private val channel = Channel<Int>()

        override suspend fun send(value: Int) {
            channel.send(value)
        }

        override suspend fun receive(): Int {
            return channel.receive()
        }
    }

    private class CancellableReusableChannel : Channel {
        private val channel = Channel<Int>()

        override suspend fun send(value: Int) {
            channel.send(value)
        }

        override suspend fun receive(): Int {
            return channel.receive()
        }
    }

    private class NonCancellableChannel : Channel {
        private val channel = Channel<Int>()

        override suspend fun send(value: Int) {
            channel.send(value)
        }

        override suspend fun receive(): Int {
            return channel.receive()
        }
    }

    private suspend fun benchmark(channel: Channel) {
        launch {
            repeat(iterations) { channel.send(it) }
        }

        launch {
            repeat(iterations) { sink = channel.receive() }
        }
    }

    @Benchmark
    fun cancellable() = runBlocking {
        val ch = CancellableChannel()
        benchmark(ch)
    }

    @Benchmark
    fun cancellableReusable() = runBlocking {
        val ch = CancellableReusableChannel()
        benchmark(ch)
    }

    @Benchmark
    fun nonCancellable() = runBlocking {
        val ch = NonCancellableChannel()
        benchmark(ch)
    }
}