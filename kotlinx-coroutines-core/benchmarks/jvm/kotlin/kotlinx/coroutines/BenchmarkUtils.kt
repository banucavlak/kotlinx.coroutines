package kotlinx.coroutines

import java.util.concurrent.*

public fun doGeomDistrWork(work: Int) {
    val successProbability = calculateGeomDistrSuccessProbability(work)
    val random = ThreadLocalRandom.current()
    while (true) {
        if (random.nextDouble() < successProbability) break
    }
}

private fun calculateGeomDistrSuccessProbability(work: Int): Double {
    return 1.0 / work
}