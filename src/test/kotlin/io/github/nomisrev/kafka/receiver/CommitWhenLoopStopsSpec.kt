package io.github.nomisrev.kafka.receiver

import io.github.nomisRev.kafka.receiver.CommitStrategy
import io.github.nomisRev.kafka.receiver.Offset
import io.github.nomisRev.kafka.receiver.ReceiverSettings
import io.github.nomisRev.kafka.receiver.internals.EventLoop
import java.time.Duration as JavaDuration
import java.util.Collections
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.consumer.OffsetCommitCallback
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD

/**
 * The Kafka client only delivers the result of an async commit from inside a later `poll`.
 * So once the poll loop has stopped, nothing resumes an [Offset.commit] that is waiting for its result:
 * it has to fail instead of suspending forever, and it has to be cancellable.
 *
 * A regression makes [Offset.commit] suspend in a way that ignores cancellation,
 * so every wait here races a real-time timeout instead of relying on cancelling the commit.
 */
@Timeout(value = 2, unit = java.util.concurrent.TimeUnit.MINUTES, threadMode = SEPARATE_THREAD)
class CommitWhenLoopStopsSpec {

  @Test
  fun `a commit that is pending when the poll loop fails, fails with the loop's failure`() = withHarness(records = 1) {
    val boom = KafkaException("poll failed")
    // Every poll after sending the commit throws, like a poison pill, so the commit's result is never delivered
    consumer.onCommitAsync = { consumer.failPolls(boom) }
    val commit = CompletableDeferred<Result<Unit>>()

    collect { loop ->
      loop.receive()
        .catch { }
        .collect { records -> commit.complete(runCatching { loop.offsetFromRecord(records.first()).commit() }) }
    }

    val result = assertNotNull(withTimeoutOrNull(WAIT) { commit.await() }, "commit() did not return")
    assertFailedBecauseReceiverFailed(boom, result)
  }

  @Test
  fun `cancelling a pending commit cancels it, and later commits still complete`() = withHarness(records = 2) {
    // Commit results are held back: the first commit stays pending until it is cancelled
    consumer.holdCommitResults = true
    val offsets = CompletableDeferred<List<Offset>>()
    collect { loop ->
      loop.receive().collect { records ->
        offsets.complete(records.map { loop.offsetFromRecord(it) })
        awaitCancellation()
      }
    }
    val received = withTimeout(WAIT) { offsets.await() }
    val first = received[0]
    val second = received[1]

    val pending = collectorScope.launch { first.commit() }
    withTimeout(WAIT) { while (consumer.commitsRequested.get() == 0) delay(10.milliseconds) }
    pending.cancel()
    assertNotNull(withTimeoutOrNull(WAIT) { pending.join() }, "cancelling commit() did not cancel it")
    assertTrue(pending.isCancelled)

    // The cancelled commit's result arrives late and is ignored, and the loop keeps committing
    consumer.holdCommitResults = false
    val next = collectorScope.async { runCatching { second.commit() } }
    val result = assertNotNull(withTimeoutOrNull(WAIT) { next.await() }, "commit() after a cancelled commit hung")
    assertNull(result.exceptionOrNull())
    assertEquals(2L, consumer.committed(setOf(PARTITION))[PARTITION]?.offset())
  }

  @Test
  fun `commit after the receiver failed fails promptly with the failure`() = withHarness(records = 1) {
    val boom = KafkaException("poll failed")
    val offset = CompletableDeferred<Offset>()
    val flowFailure = CompletableDeferred<Throwable>()
    val collector = collect { loop ->
      loop.receive()
        .catch { flowFailure.complete(it) }
        .collect { records ->
          offset.complete(loop.offsetFromRecord(records.first()))
          consumer.failPolls(boom)
        }
    }
    assertTrue(boom in withTimeout(WAIT) { flowFailure.await() }.causes())
    withTimeout(WAIT) { collector.join() }

    val result = commitWithin(withTimeout(WAIT) { offset.await() })
    assertFailedBecauseReceiverFailed(boom, result)
  }

  @Test
  fun `commit after the receiver completed fails promptly`() = withHarness(records = 1) {
    val offset = CompletableDeferred<Offset>()
    val collector = collect { loop ->
      loop.receive().take(1).collect { records -> offset.complete(loop.offsetFromRecord(records.first())) }
    }
    withTimeout(WAIT) { collector.join() }

    val result = commitWithin(withTimeout(WAIT) { offset.await() })
    val failure = assertIs<IllegalStateException>(result.exceptionOrNull())
    assertTrue(failure.causes().all { it is IllegalStateException }, "unexpected cause: ${failure.causes()}")
  }
}

private val WAIT: Duration = 10.seconds

/* With assertions on, coroutines' stack trace recovery can wrap a resumed exception in a copy of itself,
 * so exceptions are found in the cause chain rather than compared directly. */
private fun Throwable.causes(): List<Throwable> = generateSequence(this) { it.cause }.toList()

private fun assertFailedBecauseReceiverFailed(failure: Throwable, result: Result<Unit>) {
  val exception = assertIs<IllegalStateException>(result.exceptionOrNull())
  assertTrue(failure in exception.causes(), "expected $failure as cause, but was ${exception.causes()}")
}
private const val TOPIC = "commit-spec-topic"
private val PARTITION = TopicPartition(TOPIC, 0)

private fun withHarness(records: Int, test: suspend Harness.() -> Unit): Unit = runBlocking {
  val harness = Harness(TestConsumer(records))
  try {
    harness.test()
    assertEquals(emptyList(), harness.uncaught.toList(), "uncaught exceptions")
  } finally {
    harness.close()
  }
}

private class Harness(val consumer: TestConsumer) {
  val uncaught: MutableList<Throwable> = Collections.synchronizedList(ArrayList())
  private val consumerDispatcher =
    Executors.newSingleThreadExecutor { r -> Thread(r, "kotlin-kafka-commit-spec") }.asCoroutineDispatcher()
  private val collectorDispatcher =
    Executors.newSingleThreadExecutor { r -> Thread(r, "commit-spec-collector") }.asCoroutineDispatcher()
  private val recordUncaught = CoroutineExceptionHandler { _, e -> uncaught.add(e) }
  private val scope = CoroutineScope(Job() + consumerDispatcher + recordUncaught)
  // The loop reports a failure it cannot deliver to the collector's context
  val collectorScope = CoroutineScope(SupervisorJob() + collectorDispatcher + recordUncaught)

  @IgnorableReturnValue
  fun collect(block: suspend (EventLoop<String, String>) -> Unit): Job =
    collectorScope.launch {
      block(EventLoop(setOf(TOPIC), settings(), consumer, scope, currentCoroutineContext()))
    }

  /* Calls commit() and gives the outcome, or fails the test if it does not return in time. */
  suspend fun commitWithin(offset: Offset): Result<Unit> {
    val commit = collectorScope.async { runCatching { offset.commit() } }
    return assertNotNull(withTimeoutOrNull(WAIT) { commit.await() }, "commit() did not return")
  }

  suspend fun close() {
    // On a regression the collector is stuck in a commit that ignores cancellation: don't wait for it forever
    withTimeoutOrNull(WAIT) { collectorScope.coroutineContext.job.cancelAndJoin() }
    withTimeoutOrNull(WAIT) { scope.coroutineContext.job.cancelAndJoin() }
    collectorDispatcher.close()
    consumerDispatcher.close()
  }

  private fun settings(): ReceiverSettings<String, String> =
    ReceiverSettings(
      bootstrapServers = "unused:9092",
      keyDeserializer = StringDeserializer(),
      valueDeserializer = StringDeserializer(),
      groupId = "commit-spec-group",
      commitStrategy = CommitStrategy.BySize(100),
      closeTimeout = 2.seconds,
    )
}

/**
 * A [MockConsumer] that, like the real consumer, only delivers commit results from inside a later poll.
 * The plain [MockConsumer] runs the callback straight from [commitAsync].
 */
private class TestConsumer(records: Int) : MockConsumer<String, String>(OffsetResetStrategy.EARLIEST) {
  private val pollFailure = AtomicReference<RuntimeException?>()
  private val heldResults = ConcurrentLinkedQueue<() -> Unit>()
  val commitsRequested = AtomicInteger()

  @Volatile
  var holdCommitResults = false

  @Volatile
  var onCommitAsync: () -> Unit = {}

  init {
    updateBeginningOffsets(mapOf(PARTITION to 0L))
    schedulePollTask {
      rebalance(listOf(PARTITION))
      repeat(records) { addRecord(ConsumerRecord(TOPIC, 0, it.toLong(), "key-$it", "value-$it")) }
    }
  }

  /* Every poll from now on throws [e]. */
  fun failPolls(e: RuntimeException): Unit = pollFailure.set(e)

  override fun commitAsync(offsets: MutableMap<TopicPartition, OffsetAndMetadata>, callback: OffsetCommitCallback?) {
    heldResults.add { super.commitAsync(offsets, callback) }
    commitsRequested.incrementAndGet()
    onCommitAsync()
  }

  override fun poll(timeout: JavaDuration): ConsumerRecords<String, String> {
    pollFailure.get()?.let { throw it }
    if (!holdCommitResults) {
      while (true) heldResults.poll()?.invoke() ?: break
    }
    return super.poll(timeout)
  }
}
