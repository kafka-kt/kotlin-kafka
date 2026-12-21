package io.github.nomisrev.kafka.publisher

import io.github.nomisRev.kafka.publisher.PublisherSettings
import io.github.nomisRev.kafka.publisher.produce
import io.github.nomisrev.kafka.KafkaSpec.Boom
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.producer.Callback
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Test
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds

/**
 * Kafka can run send callbacks on more than one thread at once: its network thread, and the caller's thread when
 * `send` throws. A callback must be fully accounted for before the flow can complete, otherwise another callback
 * can close the flow first and the error or result of this one is lost.
 */
class FlowProduceCallbackRaceSpec {
  private val callbacks = Executors.newScheduledThreadPool(2)

  /** Completes record "0" successfully after 200ms, and fails record "1" with [Boom] after 100ms, each on its own thread. */
  private inner class TimedProducer : MockProducer<String, String>(false, StringSerializer(), StringSerializer()) {
    override fun send(record: ProducerRecord<String, String>, callback: Callback): Future<RecordMetadata> {
      val metadata = RecordMetadata(TopicPartition(record.topic(), 0), 0, 0, 0, 0, 0)
      when (record.key()) {
        "0" -> callbacks.schedule({ callback.onCompletion(metadata, null) }, 200, TimeUnit.MILLISECONDS)
        else -> callbacks.schedule({ callback.onCompletion(null, Boom) }, 100, TimeUnit.MILLISECONDS)
      }
      return CompletableFuture()
    }
  }

  @Test
  fun `a failed send is not lost when another callback completes concurrently`() = runBlocking {
    val settings = PublisherSettings(
      bootstrapServers = "unused:9092",
      keySerializer = StringSerializer(),
      valueSerializer = StringSerializer(),
      // isFatal runs while the failing callback is handled: hold it there until the successful callback has finished.
      isFatal = { Thread.sleep(300); false },
    )
    var error: Throwable? = null

    val results = withTimeout(5.seconds) {
      flowOf(ProducerRecord("topic", "0", "a"), ProducerRecord("topic", "1", "b"))
        .produce(settings, createProducer = { TimedProducer() })
        .catch { error = it }
        .toList()
    }

    callbacks.shutdown()
    assertEquals(Boom, error)
    assertEquals(listOf(true, false), results.map { it.isSuccess })
  }
}
