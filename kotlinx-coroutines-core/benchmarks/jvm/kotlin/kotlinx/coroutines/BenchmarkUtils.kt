package kotlinx.coroutines

import java.util.concurrent.*

public fun doGeomDistrWork(work: Int) {
    val successProbability = calculateGeometricDistributionSuccessProbability(work)
    val random = ThreadLocalRandom.current()
    while (true) {
        if (random.nextDouble() < successProbability) break
    }
}

private fun calculateGeometricDistributionSuccessProbability(work: Int): Double {
    return 1.0 / work
}