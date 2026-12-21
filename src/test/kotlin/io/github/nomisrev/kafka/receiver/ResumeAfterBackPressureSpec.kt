package io.github.nomisrev.kafka.receiver

import io.github.nomisRev.kafka.receiver.CommitStrategy
import io.github.nomisRev.kafka.receiver.ReceiverSettings
import io.github.nomisRev.kafka.receiver.internals.EventLoop
import io.kotest.assertions.withClue
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.comparables.shouldBeLessThan
import java.time.Duration as JavaDuration
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.WakeupException
import org.apache.kafka.common.serialization.StringDeserializer

/** Resuming after back pressure must not wait out the paused poll's `pollTimeout`. */
class ResumeAfterBackPressureSpec : FunSpec({
  test("downstream catching up resumes the partitions without waiting out the paused poll") {
    val wakeups = LinkedBlockingQueue<Unit>()
    val backPressured = CompletableDeferred<Unit>()

    val consumer = object : MockConsumer<String, String>(OffsetResetStrategy.EARLIEST) {
      private fun allPaused(): Boolean = assignment().isNotEmpty() && paused().containsAll(assignment())

      // Block like a real consumer does when everything is paused; MockConsumer returns immediately
      override fun poll(timeout: JavaDuration): ConsumerRecords<String, String> {
        if (wakeups.poll() != null) throw WakeupException()
        if (!allPaused()) return super.poll(timeout)
        backPressured.complete(Unit)
        if (wakeups.poll(timeout.toMillis(), TimeUnit.MILLISECONDS) != null) throw WakeupException()
        return ConsumerRecords.empty()
      }

      override fun wakeup() {
        wakeups.offer(Unit)
        // Widen the race window after a wakeup from the collector side
        if (!Thread.currentThread().name.startsWith(CONSUMER_THREAD)) Thread.sleep(WIDEN_WINDOW_MS)
      }
    }

    consumer.updateBeginningOffsets(mapOf(RESUME_PARTITION to 0L))
    var offset = 0L
    repeat(3) {
      consumer.schedulePollTask {
        if (offset == 0L) consumer.rebalance(listOf(RESUME_PARTITION))
        consumer.addRecord(ConsumerRecord(RESUME_TOPIC, 0, offset, "key-$offset", "value-$offset"))
        offset++
      }
    }

    val dispatcher = Executors.newSingleThreadExecutor { r -> Thread(r, CONSUMER_THREAD) }
      .asCoroutineDispatcher()
    val scope = CoroutineScope(Job() + dispatcher)
    val collectorDispatcher = Executors.newSingleThreadExecutor { r -> Thread(r, "probe-collector") }
      .asCoroutineDispatcher()
    val collectorScope = CoroutineScope(Job() + collectorDispatcher)
    val releaseCollector = CompletableDeferred<Unit>()
    val lastRecordReceived = CompletableDeferred<Unit>()
    val received = AtomicInteger(0)

    val collecting = collectorScope.launch {
      EventLoop(
        topicNames = setOf(RESUME_TOPIC),
        settings = resumeSettings(),
        consumer = consumer,
        scope = scope,
        outerContext = currentCoroutineContext(),
      ).receive().collect { records ->
        if (received.addAndGet(records.count()) == 1) releaseCollector.await()
        if (received.get() == 3) lastRecordReceived.complete(Unit)
      }
    }

    try {
      withTimeout(30.seconds) { backPressured.await() }

      val released = TimeSource.Monotonic.markNow()
      releaseCollector.complete(Unit)
      withTimeout(30.seconds) { lastRecordReceived.await() }
      val resumedAfter = released.elapsedNow()

      withClue(
        "Expected the partitions to resume as soon as downstream caught up, but the next record took " +
          "$resumedAfter, close to the $POLL_TIMEOUT poll timeout"
      ) {
        resumedAfter shouldBeLessThan POLL_TIMEOUT / 2
      }
    } finally {
      collecting.cancelAndJoin()
      collectorScope.coroutineContext[Job]?.cancelAndJoin()
      scope.coroutineContext[Job]?.cancelAndJoin()
      dispatcher.close()
      collectorDispatcher.close()
    }
  }
})

private const val CONSUMER_THREAD = "kotlin-kafka-resume-probe"
private const val WIDEN_WINDOW_MS = 300L
private val POLL_TIMEOUT = 5.seconds
private const val RESUME_TOPIC = "resume-probe-topic"
private val RESUME_PARTITION = TopicPartition(RESUME_TOPIC, 0)

private fun resumeSettings(): ReceiverSettings<String, String> =
  ReceiverSettings(
    bootstrapServers = "unused:9092",
    keyDeserializer = StringDeserializer(),
    valueDeserializer = StringDeserializer(),
    groupId = "resume-probe-group",
    commitStrategy = CommitStrategy.BySize(1),
    pollTimeout = POLL_TIMEOUT,
    closeTimeout = 5.seconds,
  )
