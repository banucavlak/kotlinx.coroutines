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
    private val channelFactory: (CoroutineScope) -> Channel<Int>,
    private val iterations: Int = 10_000
) {

    @Volatile
    private var sink: Int = 0

    @Benchmark
    fun cancellable() = runBlocking {
        val ch = channelFactory(this)
        launch {
            repeat(iterations) { ch.send(it) }
        }

        launch {
            repeat(iterations) { sink = ch.receive() }
        }
    }

    @Benchmark
    fun cancellableReusable() = runBlocking {
        val ch = channelFactory(this)
        launch {
            repeat(iterations) { ch.send(it) }
        }

        launch {
            repeat(iterations) { sink = ch.receive() }
        }
    }

    @Benchmark
    fun nonCancellable() = runBlocking {
        val ch = channelFactory(this)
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

interface Channel<T> {
    suspend fun send(value: T)
    suspend fun receive(): T
}

class CancellableChannel : Channel<Int> {
    private val channel = Channel<Int>()

    override suspend fun send(value: Int) {
        channel.send(value)
    }

    override suspend fun receive(): Int {
        return channel.receive()
    }
}

class CancellableReusableChannel : Channel<Int> {
    private val channel = Channel<Int>()

    override suspend fun send(value: Int) {
        channel.send(value)
    }

    override suspend fun receive(): Int {
        return channel.receive()
    }
}

class NonCancellableChannel : Channel<Int> {
    private val channel = Channel<Int>()

    override suspend fun send(value: Int) {
        channel.send(value)
    }

    override suspend fun receive(): Int {
        return channel.receive()
    }
}