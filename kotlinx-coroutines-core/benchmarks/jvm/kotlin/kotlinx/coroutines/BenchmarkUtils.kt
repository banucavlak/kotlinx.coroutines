package kotlinx.coroutines

import java.util.concurrent.*

public fun calculateGeometricDistribution(work: Int): Double {
    return 1.0 / work
}

public fun simulateWork(p: Double) {
    val r = ThreadLocalRandom.current()
    while (true) {
        if (r.nextDouble() < p) break
    }
}

public fun doGeomDistrWork(work: Int) {
    val p = calculateGeometricDistribution(work)
    simulateWork(p)
}