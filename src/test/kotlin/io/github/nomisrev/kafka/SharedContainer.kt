package io.github.nomisrev.kafka

import io.kotest.core.extensions.SpecExtension
import io.kotest.core.spec.Spec
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.testcontainers.containers.GenericContainer

/**
 * One container for every spec that registers it FIRST, so its other extensions find it started; stopped by
 * `ProjectConfig.afterProject`.
 *
 * Not Kotest's `TestContainerProjectExtension`: it starts the container BLOCKING from the spec constructor,
 * which on Kotest 6.3's `Dispatchers.Default` parks a thread per waiting spec and starves the rest on a small
 * CI runner. Upstream: kotest#6386 (fixed by kotest#6388) and kotest#6331.
 */
class SharedContainer<T : GenericContainer<*>>(
  private val container: T,
) : SpecExtension {
  private val startLock = Mutex()

  // `start()` returns early once a container id exists, before the wait strategy passes: wait on the lock.
  @Volatile private var started = false

  override suspend fun intercept(
    spec: Spec,
    execute: suspend (Spec) -> Unit,
  ) {
    start()
    execute(spec)
  }

  suspend fun start() {
    if (started) return
    startLock.withLock {
      if (!started) {
        runInterruptible(Dispatchers.IO) { container.start() }
        started = true
      }
    }
  }

  suspend fun stop() {
    startLock.withLock {
      if (started) runInterruptible(Dispatchers.IO) { container.stop() }
    }
  }
}
