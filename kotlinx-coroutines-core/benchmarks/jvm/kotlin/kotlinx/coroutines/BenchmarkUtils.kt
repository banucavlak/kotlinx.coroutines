package kotlinx.coroutines

import java.util.concurrent.*

public class GeometricDistributionCalculator {
    fun calculate(p: Double, r: ThreadLocalRandom): Boolean {
        return r.nextDouble() < p
    }
}

public class WorkSimulator {
    private val calculator = GeometricDistributionCalculator()

    public fun simulateWork(work: Int) {
        val p = 1.0 / work
        val r = ThreadLocalRandom.current()
        while (true) {
            if (calculator.calculate(p, r)) break
        }
    }
}

public fun doGeomDistrWork(work: Int) {
    val simulator = WorkSimulator()
    simulator.simulateWork(work)
}