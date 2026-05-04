package kotlinx.coroutines.flow

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.internal.*
import kotlinx.coroutines.flow.internal.AbortFlowException
import kotlinx.coroutines.flow.internal.unsafeFlow
import org.openjdk.jmh.annotations.*
import java.util.concurrent.*

@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
open class TakeWhileBenchmark {
    @Param("1", "10", "100", "1000")
    private var size: Int = 0

    private suspend inline fun Flow<Long>.consume() =
        filter { it % 2L != 0L }
            .map { it * it }.count()

    @Benchmark
    fun baseline() = runBlocking<Int> {
        (0L until size).asFlow().consume()
    }

    @Benchmark
    fun takeWhileDirect() = runBlocking<Int> {
        (0L..Long.MAX_VALUE).asFlow().takeWhile(TakeWhileDirectStrategy { it < size }).consume()
    }

    @Benchmark
    fun takeWhileViaCollectWhile() = runBlocking<Int> {
        (0L..Long.MAX_VALUE).asFlow().takeWhile(TakeWhileViaCollectWhileStrategy { it < size }).consume()
    }

    private suspend inline fun <T> Flow<T>.takeWhile(strategy: TakeWhileStrategy<T>): Flow<T> = strategy.takeWhile(this)

    sealed interface TakeWhileStrategy<T> {
        suspend fun takeWhile(flow: Flow<T>): Flow<T>
    }

    private class TakeWhileDirectStrategy<T>(private val predicate: suspend (T) -> Boolean) : TakeWhileStrategy<T> {
        override suspend fun takeWhile(flow: Flow<T>): Flow<T> = flow.unsafeFlow {
            try {
                flow.collect { value ->
                    if (predicate(value)) emit(value)
                    else throw AbortFlowException(this)
                }
            } catch (e: AbortFlowException) {
                e.checkOwnership(owner = this)
            }
        }
    }

    private class TakeWhileViaCollectWhileStrategy<T>(private val predicate: suspend (T) -> Boolean) : TakeWhileStrategy<T> {
        override suspend fun takeWhile(flow: Flow<T>): Flow<T> = flow.unsafeFlow {
            // This return is needed to work around a bug in JS BE: KT-39227
            return@unsafeFlow flow.collectWhile { value ->
                if (predicate(value)) {
                    emit(value)
                    true
                } else {
                    false
                }
            }
        }
    }

    companion object {
        fun TakeWhileDirectStrategy(predicate: suspend (Long) -> Boolean) = TakeWhileDirectStrategy(predicate)
        fun TakeWhileViaCollectWhileStrategy(predicate: suspend (Long) -> Boolean) = TakeWhileViaCollectWhileStrategy(predicate)
    }
}