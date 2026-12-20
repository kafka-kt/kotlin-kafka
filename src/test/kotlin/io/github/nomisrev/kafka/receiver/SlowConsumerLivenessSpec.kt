package io.github.nomisrev.kafka.receiver

import io.github.nomisRev.kafka.await
import io.github.nomisRev.kafka.receiver.KafkaReceiver
import io.github.nomisRev.kafka.receiver.ReceiverRecord
import io.github.nomisRev.kafka.receiver.ReceiverSettings
import io.github.nomisrev.kafka.KafkaSpec
import io.kotest.assertions.withClue
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.flow.withIndex
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import java.time.Duration as JavaDuration
import java.util.Properties
import java.util.UUID
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.times

/** A collector suspended past `max.poll.interval.ms` must not get the consumer kicked from its group. */
class SlowConsumerLivenessSpec : KafkaSpec({

  val maxPollInterval = 2.seconds
  val processingDelay = 4 * maxPollInterval

  fun KafkaSpec.TopicTestScope.slowConsumerSettings(groupId: String): ReceiverSettings<String, String> =
    receiverSetting().copy(
      groupId = groupId,
      pollTimeout = 100.milliseconds,
      properties = Properties().apply {
        put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, maxPollInterval.inWholeMilliseconds.toString())
        put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "10")
      }
    )

  suspend fun memberIds(groupId: String): List<String> = admin {
    describeConsumerGroups(listOf(groupId)).describedGroups().getValue(groupId).await()
      .members().map { it.consumerId() }
  }

  suspend fun <K, V> Flow<ReceiverRecord<K, V>>.collectN(n: Int): Unit =
    take(n).collect { it.offset.acknowledge() }

  suspend fun suspendPastMaxPollInterval(records: Int): Unit =
    withTopic(partitions = 1) {
      publishToKafka((0 until records).map { createProducerRecord(it, partitions = 1) })
      val groupId = "liveness-${UUID.randomUUID()}"
      withContext(Dispatchers.Default) {
        val received = KafkaReceiver(slowConsumerSettings(groupId))
          .receive(topic.name())
          .take(records)
          .withIndex()
          .map { (index, value) ->
            val record = value
            if (index == 0) {
              val before = memberIds(groupId)
              before shouldHaveSize 1

              delay(processingDelay)

              val during = memberIds(groupId)
              withClue("Consumer lost its group membership while the collector was suspended") {
                during shouldBe before
              }
            }
            record.offset.acknowledge()
            record.value()
          }.toList()

        received shouldBe (0 until records).map { "Message $it" }
      }
      // KafkaSpec expects an empty topic afterwards
      KafkaReceiver().receive(topic.name()).collectN(records)
    }

  // Control: proves the settings above are strict enough to catch the problem
  test("blocking a plain KafkaConsumer past max poll interval loses the group membership") {
    withTopic(partitions = 1) {
      publishToKafka((0 until 200).map { createProducerRecord(it, partitions = 1) })
      val groupId = "liveness-control-${UUID.randomUUID()}"
      val properties = slowConsumerSettings(groupId).toProperties()
      withContext(Dispatchers.IO) {
        KafkaConsumer(properties, StringDeserializer(), StringDeserializer()).use { consumer ->
          consumer.subscribe(listOf(topic.name()))
          while (consumer.poll(JavaDuration.ofMillis(100)).isEmpty) Unit
          memberIds(groupId) shouldHaveSize 1

          Thread.sleep(processingDelay.inWholeMilliseconds)

          withClue("Expected the blocked consumer to have left the group") {
            memberIds(groupId).shouldBeEmpty()
          }
        }
      }
      // KafkaSpec expects an empty topic afterwards
      KafkaReceiver().receive(topic.name()).collectN(200)
    }
  }

  test("suspending the collector past max poll interval keeps the group membership") {
    suspendPastMaxPollInterval(records = 200)
  }

  // Too few records to fill the buffers
  test("suspending the collector past max poll interval without a backlog keeps the group membership") {
    suspendPastMaxPollInterval(records = 5)
  }
})
