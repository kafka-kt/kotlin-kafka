package io.github.nomisrev.kafka

import io.github.nomisRev.kafka.AdminSettings
import io.github.nomisRev.kafka.NothingDeserializer
import io.github.nomisRev.kafka.NothingSerializer
import io.github.nomisRev.kafka.publisher.Acks
import io.github.nomisRev.kafka.publisher.PublisherSettings
import io.github.nomisRev.kafka.receiver.AutoOffsetReset
import io.github.nomisRev.kafka.receiver.ReceiverSettings
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeSameInstanceAs
import java.util.Properties

private fun props(vararg pairs: Pair<String, Any>): Properties =
  Properties().apply { putAll(pairs.toMap()) }

class SettingsFromPropertiesSpec : FunSpec({

  test("AdminSettings reads bootstrap servers") {
    val properties = props(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092", "client.id" to "admin")
    val settings = AdminSettings(properties)
    settings.bootstrapServer shouldBe "localhost:9092"
    settings.properties()["client.id"] shouldBe "admin"
  }

  test("AdminSettings joins list bootstrap servers") {
    val properties = props(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to listOf("a:9092", "b:9092"))
    AdminSettings(properties).bootstrapServer shouldBe "a:9092,b:9092"
  }

  test("AdminSettings fails without bootstrap servers") {
    val message = shouldThrow<IllegalArgumentException> { AdminSettings(Properties()) }.message
    message shouldBe "Missing required property 'bootstrap.servers'"
  }

  test("ReceiverSettings reads required and optional properties") {
    val properties = props(
      ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
      ConsumerConfig.GROUP_ID_CONFIG to "group",
      ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "latest",
    )
    val settings = ReceiverSettings(properties, StringDeserializer(), StringDeserializer())
    settings.bootstrapServers shouldBe "localhost:9092"
    settings.groupId shouldBe "group"
    settings.autoOffsetReset shouldBe AutoOffsetReset.Latest
    settings.properties shouldBeSameInstanceAs properties
  }

  test("ReceiverSettings without key uses NothingDeserializer and defaults auto offset reset") {
    val properties = props(
      ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
      ConsumerConfig.GROUP_ID_CONFIG to "group",
    )
    val settings = ReceiverSettings(properties, StringDeserializer())
    settings.keyDeserializer shouldBeSameInstanceAs NothingDeserializer
    settings.autoOffsetReset shouldBe AutoOffsetReset.Earliest
  }

  test("ReceiverSettings fails without group id") {
    val properties = props(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092")
    val message = shouldThrow<IllegalArgumentException> {
      ReceiverSettings(properties, StringDeserializer())
    }.message
    message shouldBe "Missing required property 'group.id'"
  }

  test("ReceiverSettings fails with invalid auto offset reset") {
    val properties = props(
      ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
      ConsumerConfig.GROUP_ID_CONFIG to "group",
      ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "wrong",
    )
    val message = shouldThrow<IllegalArgumentException> {
      ReceiverSettings(properties, StringDeserializer())
    }.message
    message shouldBe "Invalid value 'wrong' for property 'auto.offset.reset', expected one of earliest, latest, none"
  }

  test("PublisherSettings reads required and optional properties") {
    val properties = props(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
      ProducerConfig.ACKS_CONFIG to "1",
    )
    val settings = PublisherSettings(properties, StringSerializer(), StringSerializer())
    settings.bootstrapServers shouldBe "localhost:9092"
    settings.acknowledgments shouldBe Acks.One
    settings.properties shouldBeSameInstanceAs properties
  }

  test("PublisherSettings without key maps -1 acks to All") {
    val properties = props(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
      ProducerConfig.ACKS_CONFIG to "-1",
    )
    val settings = PublisherSettings(properties, StringSerializer())
    settings.keySerializer shouldBeSameInstanceAs NothingSerializer
    settings.acknowledgments shouldBe Acks.All
  }

  test("PublisherSettings fails without bootstrap servers") {
    val message = shouldThrow<IllegalArgumentException> {
      PublisherSettings(Properties(), StringSerializer())
    }.message
    message shouldBe "Missing required property 'bootstrap.servers'"
  }
})
