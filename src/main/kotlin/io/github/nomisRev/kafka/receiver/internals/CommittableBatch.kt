package io.github.nomisRev.kafka.receiver.internals

import io.github.nomisRev.kafka.receiver.Offset
import kotlinx.coroutines.CancellableContinuation
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.LinkedList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.Consumer
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

private val logger: Logger =
  LoggerFactory.getLogger(CommittableBatch::class.java)

// TODO Replaced @Synchronized with Mutex & Atomic depending on usages
internal class CommittableBatch {
  private var outOfOrderCommits = false
  private val consumedOffsets: MutableMap<TopicPartition, Long> = HashMap()
  private val uncommitted: MutableMap<TopicPartition, MutableList<Long>> = HashMap()
  private val deferred: MutableMap<TopicPartition, MutableList<Long>> = HashMap()
  
  private val latestOffsets: MutableMap<TopicPartition, Long> = HashMap()
  private var batchSize = 0
  private var continuations: MutableList<PendingCommit> = ArrayList()

  /* Every [Offset.commit] that has not completed yet: the ones waiting in [continuations] for the next commit,
   * and the ones that are part of a commit that is in flight.
   * This is what lets [terminate] fail all of them when the poll loop stops, after which nothing would resume them. */
  private val awaiting: MutableSet<PendingCommit> = LinkedHashSet()

  /* Set once by [terminate], when the poll loop has stopped for good. */
  private var terminated = false
  private var terminationCause: Throwable? = null
  
  // Called from only from suspend code
  @Synchronized
  fun updateOffset(topicPartition: TopicPartition, offset: Long): Int {
    if (outOfOrderCommits) {
      val uncommittedThisTP: List<Long>? = uncommitted[topicPartition]
      if (uncommittedThisTP != null && uncommittedThisTP.contains(offset)) {
        val offsets = deferred.computeIfAbsent(
          topicPartition
        ) { _: TopicPartition? -> LinkedList() }
        if (!offsets.contains(offset)) {
          offsets.add(offset)
          batchSize++
        }
      } else {
        logger.debug("No uncommitted offset for {}@{}, partition revoked?", topicPartition, offset)
      }
    } else if (offset != consumedOffsets.put(topicPartition, offset)) {
      batchSize++
    }
    return batchSize
  }
  
  /**
   * Registers [pending] to be completed by the next commit.
   * Returns `false`, without registering it, when the poll loop has already stopped since no commit will run anymore.
   *
   * Called from [Offset.commit] on the user's thread.
   */
  @Synchronized
  fun addContinuation(pending: PendingCommit): Boolean {
    if (terminated) return false
    // Cancelled before it got here, see [removeContinuation]
    if (pending.isCompleted) return true
    continuations.add(pending)
    awaiting.add(pending)
    return true
  }

  /* Called when an [Offset.commit] is cancelled, from the cancelling thread. */
  @Synchronized
  fun removeContinuation(pending: PendingCommit) {
    continuations.remove(pending)
    awaiting.remove(pending)
  }

  /* Called once a [PendingCommit] has completed, from any thread. */
  @Synchronized
  fun forget(pending: PendingCommit) {
    awaiting.remove(pending)
  }

  @Synchronized
  fun isTerminated(): Boolean = terminated

  /* What [terminate] was called with: the loop's failure, or `null` when it completed without one. */
  @Synchronized
  fun terminationCause(): Throwable? = terminationCause

  /**
   * Marks the poll loop as stopped for good: nothing will resume a waiting [Offset.commit] anymore.
   * Returns every commit that has not completed yet, for the caller to fail outside the lock,
   * and makes every later [addContinuation] return `false`.
   * Only the first call has any effect, so the first [cause] is the one that is kept.
   */
  @Synchronized
  fun terminate(cause: Throwable?): List<PendingCommit> {
    if (terminated) return emptyList()
    terminated = true
    terminationCause = cause
    val pending = awaiting.toList()
    awaiting.clear()
    continuations.clear()
    return pending
  }
  
  // called from suspend code
  @Synchronized
  fun batchSize(): Int =
    batchSize
  
  // Called from suspend poll
  @Synchronized
  fun addUncommitted(records: ConsumerRecords<*, *>) {
    records.partitions().forEach { tp: TopicPartition ->
      val offsets = uncommitted.computeIfAbsent(tp) { _: TopicPartition -> LinkedList() }
      records.records(tp).forEach { record ->
        if (!offsets.contains(record.offset())) {
          offsets.add(record.offset())
        }
      }
    }
  }
  
  // Called from ConsumerRebalanceListener, thus from our single threaded kafka dispatcher
  @Synchronized
  fun onPartitionsRevoked(revoked: Collection<TopicPartition>) {
    revoked.forEach(Consumer { part: TopicPartition ->
      uncommitted.remove(part)
      deferred.remove(part)
    })
  }
  
  // Called from suspend poll, and getAndClearOffsets
  @Synchronized
  fun deferredCount(): Int {
    var count = 0
    for (offsets in deferred.values) {
      count += offsets.size
    }
    return count
  }
  
  // Called from commit, which is only called from suspend poll/close code (running on single threaded kafka dispatcher)
  // **or** ConsumerRebalanceListener, thus from our single threaded kafka dispatcher
  @Synchronized
  fun getAndClearOffsets(): CommitArgs {
    val offsetMap: MutableMap<TopicPartition, OffsetAndMetadata> = HashMap()
    if (outOfOrderCommits) {
      deferred.forEach { [tp: TopicPartition, offsets: MutableList<Long>] ->
        if (offsets.isNotEmpty()) {
          offsets.sort()
          val uncomittedThisPart: MutableList<Long> = uncommitted[tp]!!
          var lastThisPart: Long = -1
          while (offsets.isNotEmpty() && offsets[0] == uncomittedThisPart[0]) {
            lastThisPart = offsets[0]
            offsets.removeAt(0)
            uncomittedThisPart.removeAt(0)
          }
          if (lastThisPart >= 0) {
            offsetMap[tp] = OffsetAndMetadata(lastThisPart + 1)
          }
        }
      }
      batchSize = deferredCount()
    } else {
      latestOffsets.putAll(consumedOffsets)
      val iterator: MutableIterator<Map.Entry<TopicPartition, Long>> = consumedOffsets.entries.iterator()
      while (iterator.hasNext()) {
        val (key, value) = iterator.next()
        offsetMap[key] = OffsetAndMetadata(value + 1)
        iterator.remove()
      }
      batchSize = 0
    }
    val currentCallbackEmitters: MutableList<PendingCommit>?
    if (continuations.isNotEmpty()) {
      currentCallbackEmitters = continuations
      continuations = ArrayList()
    } else currentCallbackEmitters = null
    return CommitArgs(offsetMap, currentCallbackEmitters)
  }
  
  // Called from commitFailure, could be `suspend` if `commit` becomes `suspend`.
  @Synchronized
  fun restoreOffsets(commitArgs: CommitArgs, restoreCallbackEmitters: Boolean) {
    // Restore offsets that haven't been updated.
    if (outOfOrderCommits) {
      commitArgs.offsets.forEach { [tp: TopicPartition, offset: OffsetAndMetadata] ->
        deferred[tp]!!
          .add(0, offset.offset() - 1)
        uncommitted[tp]!!.add(0, offset.offset() - 1)
      }
    } else {
      commitArgs.offsets.forEach { [topicPart, value] ->
        val offset = value.offset()
        val latestOffset = latestOffsets[topicPart]
        if (latestOffset == null || latestOffset <= offset - 1) consumedOffsets.putIfAbsent(topicPart, offset - 1)
      }
    }
    
    // If suspend failed after maxAttempts or due to fatal error, Continuation emitters are not restored.
    // A new suspend fun will result in a new Continuation
    // If suspend status is not being updated because commits are attempted again by KafkaReceiver,
    // restore the emitters for the next attempt.
    // The ones that completed meanwhile (cancelled, or failed by [terminate]) are dropped,
    // and commits that were added while this one was in flight are kept rather than overwritten.
    if (restoreCallbackEmitters && commitArgs.continuations != null) {
      continuations.addAll(0, commitArgs.continuations.filterNot { it.isCompleted })
    }
  }
  
  class CommitArgs internal constructor(
    val offsets: Map<TopicPartition, OffsetAndMetadata>,
    val continuations: MutableList<PendingCommit>?,
  )
}

/**
 * A suspended [Offset.commit].
 * It is completed exactly once: by the commit's result, by the poll loop stopping, or by cancelling the caller.
 * Whichever comes first wins, and the others are ignored, so a commit callback that arrives after the caller was
 * cancelled, or after the loop already failed it, does nothing.
 */
internal class PendingCommit(
  private val continuation: CancellableContinuation<Unit>,
  private val onCompleted: (PendingCommit) -> Unit,
) {
  private val completed = AtomicBoolean(false)

  val isCompleted: Boolean
    get() = completed.get()

  fun succeed() {
    if (completed.compareAndSet(false, true)) {
      onCompleted(this)
      continuation.resume(Unit)
    }
  }

  fun fail(exception: Throwable) {
    if (completed.compareAndSet(false, true)) {
      onCompleted(this)
      continuation.resumeWithException(exception)
    }
  }

  /* The caller was cancelled: the continuation is already resumed with a CancellationException. */
  fun cancelled() {
    completed.set(true)
  }
}
