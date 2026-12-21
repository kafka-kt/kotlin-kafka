package io.github.nomisrev.kafka.receiver

import io.github.nomisRev.kafka.receiver.KafkaReceiver
import io.github.nomisrev.kafka.KafkaSpec
import java.util.Collections
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.errors.RecordDeserializationException
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.Deserializer
import org.junit.jupiter.api.Test

/**
 * A record that cannot be deserialized makes the consumer's next poll throw, which ends the poll loop.
 * A commit that is waiting for its result at that point used to suspend forever, even inside a timeout,
 * since the result of an async commit is only delivered from inside a later poll.
 */
class CommitBeforePoisonPillSpec : KafkaSpec() {

  @Test
  fun `a commit pending when a poison pill ends the poll loop fails with the deserialization error`() =
    withTopic(partitions = 1) {
      publishToKafka(listOf("fine-0", "poison", "fine-2").map { ProducerRecord(topic.name(), it, it) })
      val settings =
        receiverSetting().copy(valueDeserializer = PoisonPillDeserializer(), groupId = "poison-${UUID.randomUUID()}")
      val seen = Collections.synchronizedList(ArrayList<String>())
      val commit = CompletableDeferred<Result<Unit>>()
      val outcome = CompletableDeferred<Result<Unit>>()
      // A regression suspends commit() in a way that ignores cancellation, so it runs apart from the test's coroutine
      val collectorScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

      try {
        collectorScope.launch {
          outcome.complete(runCatching {
            // Without the buffer of receive(String): the collector is suspended in commit() when the loop fails
            KafkaReceiver(settings).receive(setOf(topic.name())).collect {
              seen += it.value()
              commit.complete(runCatching { it.offset.commit() })
              commit.await().getOrThrow()
            }
          })
        }
        /* The receive flow itself ends with the RecordDeserializationException: commit-on-close polls again,
         * hits the poison pill again, and that replaces the commit's failure. */
        val result = withContext(Dispatchers.Default) { withTimeoutOrNull(30.seconds) { outcome.await() } }
        assertNotNull(result, "the receiver hung after the poison pill, having received $seen")
        assertEquals(listOf("fine-0"), seen.toList())

        val failure = assertIs<IllegalStateException>(commit.await().exceptionOrNull())
        // Stack trace recovery can wrap the cause in a copy of itself
        val cause = generateSequence(failure.cause) { it.cause }.filterIsInstance<RecordDeserializationException>()
        assertEquals(1L, assertNotNull(cause.firstOrNull(), "unexpected cause: ${failure.cause}").offset())
      } finally {
        collectorScope.cancel()
        // Drain with the spec's group, whose plain String deserializer reads the poison pill fine
        withContext(Dispatchers.Default) {
          withTimeout(30.seconds) {
            KafkaReceiver().receive(topic.name()).take(3).collect { it.offset.acknowledge() }
          }
        }
      }
    }
}

/* A named class: ReceiverSettings.toProperties() needs a qualified name for the deserializer. */
class PoisonPillDeserializer : Deserializer<String> {
  override fun deserialize(topic: String?, data: ByteArray?): String? {
    val value = data?.decodeToString()
    if (value == "poison") throw SerializationException("Cannot deserialize $value")
    return value
  }
}
