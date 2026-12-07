package com.maslov.service;

import com.maslov.dto.CommentEvent;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Service
public class CommentConsumerService {

    private final CommentSender sender;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    // Храним и само событие, и его Acknowledgment, чтобы закоммитить оффсет только после отправки
    private record QueuedItem(
            ConsumerRecord<String, CommentEvent> record,
            OffsetState state
    ) {
    }

    // Состояние конкретного оффсета для упорядоченного коммита
    private static final class OffsetState {
        final long offset;
        final Acknowledgment ack;
        volatile boolean completed = false;

        OffsetState(long offset, Acknowledgment ack) {
            this.offset = offset;
            this.ack = ack;
        }
    }

    // Изолированный буфер и трекер оффсетов на каждую партицию
    private final ConcurrentHashMap<TopicPartition, BlockingQueue<QueuedItem>> partitionBuffers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<TopicPartition, ConcurrentLinkedQueue<OffsetState>> partitionTrackers = new ConcurrentHashMap<>();

    private static final int BATCH_SIZE_LIMIT = 50;
    private static final int PARTITION_BUFFER_CAPACITY = 250; // Лимит на 1 партицию (защита от OOM)
    private static final String DLT_TOPIC = "comments-topic.DLT";
    private static final String ORIGINAL_TOPIC = "comments-topic";

    // Семафор — лимит на *одновременные вызовы* send.
    // Не держит поток: tryAcquire(50ms) либо пустил, либо сразу
    // отказал — вызывающий поток не висит, он вернулся в пул.
    // Это то, что делал @Bulkhead(SEMAPHORE), но вне аннотации —
    // поэтому не конфликтует с тем, что send возвращает CompletableFuture.
    private final Semaphore sendPermits;
    private static final AtomicInteger OFFLOAD_SEQ = new AtomicInteger(0);

    private static final Executor SEND_OFFLOAD = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors(),
            r -> {
                Thread t = new Thread(r, "send-offload-" + OFFLOAD_SEQ.incrementAndGet());
                t.setDaemon(true);
                return t;
            });

    public CommentConsumerService(CommentSender sender,
                                  KafkaTemplate<String, Object> kafkaTemplate,
                                  @Value("${comment.sender.max-concurrent-sends:20}") int maxConcurrentSends) {
        this.sender = sender;
        this.kafkaTemplate = kafkaTemplate;
        // Семафор срабатывает РАНЬШЕ пула: maxConcurrentSends × 0.8.
        // Иначе пул кончится первым — получите RejectedExecutionException
        // там, где должны были BulkheadExceededException за 50 мс.
        this.sendPermits = new Semaphore(Math.max(1, (int) (maxConcurrentSends * 0.8)));
    }

    // ── 3. Исключения — три разных, не один RuntimeException. ──

    /**
     * Слишком много одновременных send. Тег: send.permits.exhausted.
     */
    static final class BulkheadExceededException extends RuntimeException {
        BulkheadExceededException(String msg) {
            super(msg);
        }
    }

    /**
     * Нас прервали (shutdown / cancel / таймаут выше). Тег: send.interrupted.
     */
    static final class BulkheadInterruptedException extends RuntimeException {
        BulkheadInterruptedException(String msg, Throwable cause) {
            super(msg, cause);
        }
    }

    /**
     * Сам send упал (бизнес-ошибка / @TimeLimiter). Тег: send.failed.
     */
    // — не своё исключение: CompletionException от sender.send. Не оборачивать —
    // иначе сольётся с двумя выше в один тег.

    // ── 4. Точка входа ──
    @KafkaListener(
            topics = "comments-topic",
            groupId = "comment-group-id",
            concurrency = "3",
            containerFactory = "singleFactory"
    )
    public void listen(ConsumerRecord<String, CommentEvent> record, Acknowledgment ack) throws InterruptedException {
        log.debug("Message received from Kafka. Key: {}", record.key());
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        ConcurrentLinkedQueue<OffsetState> tracker = partitionTrackers.computeIfAbsent(tp, k -> new ConcurrentLinkedQueue<>());
        BlockingQueue<QueuedItem> buffer = partitionBuffers.computeIfAbsent(tp, k -> new LinkedBlockingQueue<>(PARTITION_BUFFER_CAPACITY));

        OffsetState state = new OffsetState(record.offset(), ack);

        if (record.value() == null) {
            state.completed = true;
            tracker.add(state);
            advancePartitionOffset(tp, tracker);
            return;
        }

        try {
            // Сначала кладем в ограниченный буфер (если полон — поток этой партиции ждет)
            // Важно: сначала добавляем в tracker, потом в buffer, чтобы не нарушить порядок оффсетов
            synchronized (tracker) {
                if (!buffer.offer(new QueuedItem(record, state))) {
                    // Если буфер полон, выходим из synchronized и ждем места через put()
                } else {
                    tracker.add(state);
                    if (buffer.size() >= BATCH_SIZE_LIMIT) {
                        flushPartitionAsync(tp, buffer, tracker);
                    }
                    return;
                }
            }

            // Блокирующее ожидание места в буфере партиции (backpressure)
            QueuedItem item = new QueuedItem(record, state);
            buffer.put(item);
            tracker.add(state);

            if (buffer.size() >= BATCH_SIZE_LIMIT) {
                flushPartitionAsync(tp, buffer, tracker);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.warn("Partition {} buffer put interrupted at offset {}", tp, record.offset(), ie);
        }
    }

    @Scheduled(fixedRate = 5000)
    public void flushBufferScheduled() {
        partitionBuffers.forEach((tp, buffer) -> {
            if (!buffer.isEmpty()) {
                ConcurrentLinkedQueue<OffsetState> tracker = partitionTrackers.get(tp);
                if (tracker != null) {
                    flushPartitionAsync(tp, buffer, tracker);
                }
            }
        });
    }

    // ── 2. Сброс батча строго в рамках одной партиции ──
    private void flushPartitionAsync(TopicPartition tp,
                                     BlockingQueue<QueuedItem> buffer,
                                     ConcurrentLinkedQueue<OffsetState> tracker) {
        List<QueuedItem> items = new ArrayList<>(BATCH_SIZE_LIMIT);
        buffer.drainTo(items, BATCH_SIZE_LIMIT);
        if (items.isEmpty()) {
            return;
        }

        List<CommentEvent> batchToSend = items.stream()
                .map(item -> item.record().value())
                .toList();

        log.info("Sending batch for partition {}. Size: {}, offsets: {}..{}",
                tp, batchToSend.size(), items.get(0).record().offset(), items.get(items.size() - 1).record().offset());

        CompletableFuture<Void> chain = CompletableFuture.runAsync(() -> {
                    try {
                        if (!sendPermits.tryAcquire(50, TimeUnit.MILLISECONDS)) {
                            throw new BulkheadExceededException("send permits exhausted");
                        }
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new BulkheadInterruptedException("send interrupted while waiting for permit", ie);
                    }
                }, SEND_OFFLOAD)
                .thenCompose(v -> {
                    try {
                        return sender.send(batchToSend).whenComplete((res, ex) -> sendPermits.release());
                    } catch (Throwable syncEx) {
                        sendPermits.release();
                        return CompletableFuture.failedFuture(syncEx);
                    }
                })
                .thenAccept(v -> {
                    items.forEach(item -> item.state().completed = true);
                    advancePartitionOffset(tp, tracker);
                })
                .exceptionallyCompose(ex -> {
                    log.error("Batch send failed for partition {}, evacuating to DLT", tp, ex);
                    return sendToDLT(tp, items, tracker, ex)
                            .exceptionally(dltEx -> {
                                log.error("DLT write failed for partition {}", tp, dltEx);
                                return null;
                            })
                            .thenApply(v -> (Void) null);  // гарантируем success, иначе chain.exceptionally() ловит повторно
                });

        chain.exceptionally(e -> {
            log.error("Flush chain failed outside send/DLT path for partition {}", tp, e);
            return null;
        });
    }

    // ── 3. Продвижение оффсета строго по порядку ──
    private void advancePartitionOffset(TopicPartition tp, ConcurrentLinkedQueue<OffsetState> tracker) {
        OffsetState lastContiguousCompleted = null;

        // Синхронизируемся на трекере партиции, чтобы два потока не сдвинули оффсет одновременно
        synchronized (tracker) {
            while (!tracker.isEmpty() && tracker.peek().completed) {
                lastContiguousCompleted = tracker.poll();
            }
            if (lastContiguousCompleted != null) {
                // Подтверждаем только последний непрерывный оффсет в этой партиции
                lastContiguousCompleted.ack.acknowledge();
                log.debug("Committed contiguous offset {} for partition {}", lastContiguousCompleted.offset, tp);
            }
        }
    }

    private CompletableFuture<Void> sendToDLT(TopicPartition tp,
                                              List<QueuedItem> items,
                                              ConcurrentLinkedQueue<OffsetState> tracker,
                                              Throwable e) {
        List<CompletableFuture<Void>> futures = new ArrayList<>(items.size());

        for (QueuedItem item : items) {
            CommentEvent event = item.record().value();
            String key = item.record().key() != null
                    ? item.record().key()
                    : (event.getBookId() != null ? event.getBookId().toString() : "bulk-err");

            ProducerRecord<String, Object> dltRecord = new ProducerRecord<>(DLT_TOPIC, key, event);
            dltRecord.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, ORIGINAL_TOPIC.getBytes(StandardCharsets.UTF_8));
            dltRecord.headers().add(KafkaHeaders.DLT_EXCEPTION_MESSAGE,
                    (e.getMessage() != null ? e.getMessage() : e.getClass().getName()).getBytes(StandardCharsets.UTF_8));

            futures.add(
                    kafkaTemplate.send(dltRecord)
                            .exceptionally(ex -> {
                                log.error("Failed to send to DLT (partition {}, offset {}): {}",
                                        tp, item.record().offset(), e.getMessage(), ex);
                                return null;
                            })
                            .thenAccept(result -> {
                                if (result != null) {
                                    item.state().completed = true;
                                    advancePartitionOffset(tp, tracker);
                                }
            // Если result == null (DLT недоступен), completed остаётся false.
            // advancePartitionOffset остановится на этом сообщении и не закоммитит последующие!
                            })
            );
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }
}
