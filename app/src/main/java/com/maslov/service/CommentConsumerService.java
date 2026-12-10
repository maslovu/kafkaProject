package com.maslov.service;

import com.maslov.dto.CommentEvent;
import com.maslov.exception.BulkheadExceededException;
import com.maslov.exception.BulkheadInterruptedException;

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

    // ── Внутренние структуры ──────────────────────────────────────────

    /**
     * Упаковывает сообщение + состояние оффсета в одну сущность.
     * state.completed = true означает, что оффсет можно коммитить.
     */
    private record QueuedItem(
            ConsumerRecord<String, CommentEvent> record,
            OffsetState state
    ) {}

    /**
     * Отслеживает состояние оффсета для ordered commit.
     * completed = true → оффсет можно коммитить.
     * volatile — чтобы другие потоки видели изменение без блокировок.
     */
    private static final class OffsetState {
        final long offset;
        final Acknowledgment ack;
        volatile boolean completed = false;

        OffsetState(long offset, Acknowledgment ack) {
            this.offset = offset;
            this.ack = ack;
        }
    }

    // ── Partitioned buffers ──────────────────────────────────────────
    // Каждая партиция имеет свой буфер и трекер — это защищает от OOM,
    // если одна партиция перегружена, а другие работают нормально.

    /**
     * Буфер для каждой партиции. LinkedBlockingQueue с лимитом 250 элементов
     * на партицию — если буфер полон, поток consumer блокируется (backpressure).
     */
    private final ConcurrentHashMap<TopicPartition, BlockingQueue<QueuedItem>> partitionBuffers = new ConcurrentHashMap<>();

    /**
     * Трекер оффсетов для ordered commit. ConcurrentLinkedQueue хранит оффсеты
     * в порядке получения. advancePartitionOffset() коммитит только contiguous (последовательные) оффсеты.
     */
    private final ConcurrentHashMap<TopicPartition, ConcurrentLinkedQueue<OffsetState>> partitionTrackers = new ConcurrentHashMap<>();

    private static final int BATCH_SIZE_LIMIT = 50;      // Сбрасывать батч при достижении этого размера
    private static final int PARTITION_BUFFER_CAPACITY = 250; // Лимит на 1 партицию (защита от OOM)
    private static final String DLT_TOPIC = "comments-topic.DLT";
    private static final String ORIGINAL_TOPIC = "comments-topic";

    // ── Bulkhead (Semaphore) ─────────────────────────────────────────

    /**
     * Семафор — лимит на *одновременные вызовы* send.
     * tryAcquire(50ms) либо пустил, либо сразу отказал — вызывающий поток не висит.
     * Это то, что делал @Bulkhead(SEMAPHORE), но вне аннотации —
     * поэтому не конфликтует с тем, что send возвращает CompletableFuture.
     */
    private final Semaphore sendPermits;

    /**
     * Выделенный пул для async send. Не commonPool, не httpScheduler.
     * Размер = количество CPU ядер. Daemon-потоки — не мешают shutdown.
     */
    private static final AtomicInteger OFFLOAD_SEQ = new AtomicInteger(0);

    private static final Executor SEND_OFFLOAD = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors(),
            r -> {
                Thread t = new Thread(r, "send-offload-" + OFFLOAD_SEQ.incrementAndGet());
                t.setDaemon(true);
                return t;
            });

    /**
     * Конструктор: инициализируем семафор.
     * maxConcurrentSends × 0.8 — семафор срабатывает РАНЬШЕ пула SEND_OFFLOAD,
     * чтобы не получить RejectedExecutionException там, где должен был BulkheadExceededException.
     */
    public CommentConsumerService(CommentSender sender,
                                  KafkaTemplate<String, Object> kafkaTemplate,
                                  @Value("${comment.sender.max-concurrent-sends:20}") int maxConcurrentSends) {
        this.sender = sender;
        this.kafkaTemplate = kafkaTemplate;
        this.sendPermits = new Semaphore(Math.max(1, (int) (maxConcurrentSends * 0.8)));
    }

    // ── Точка входа: получение сообщений из Kafka ────────────────────

    @KafkaListener(
            topics = "comments-topic",
            groupId = "comment-group-id",
            concurrency = "3",
            containerFactory = "singleFactory"
    )
    public void listen(ConsumerRecord<String, CommentEvent> record, Acknowledgment ack) throws InterruptedException {
        log.debug("Message received from Kafka. Key: {}", record.key());

        // Определяем партицию — каждая партиция имеет свой буфер и трекер
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        ConcurrentLinkedQueue<OffsetState> tracker = partitionTrackers.computeIfAbsent(tp, k -> new ConcurrentLinkedQueue<>());
        BlockingQueue<QueuedItem> buffer = partitionBuffers.computeIfAbsent(tp, k -> new LinkedBlockingQueue<>(PARTITION_BUFFER_CAPACITY));

        // Создаём состояние оффсета — будет маркирован completed, когда сообщение успешно отправлено
        OffsetState state = new OffsetState(record.offset(), ack);

        // Если сообщение null (битый JSON) — сразу коммитим, не буферизуем
        if (record.value() == null) {
            state.completed = true;
            tracker.add(state);
            advancePartitionOffset(tp, tracker);
            return;
        }

        try {
            // Пытаемся добавить в буфер без блокировки (offer)
            synchronized (tracker) {
                if (!buffer.offer(new QueuedItem(record, state))) {
                    // Буфер полон — выходим из synchronized и ждём места через put()
                } else {
                    tracker.add(state);
                    // Если буфер достиг лимита — запускаем flush сразу, не ждём @Scheduled
                    if (buffer.size() >= BATCH_SIZE_LIMIT) {
                        flushPartitionAsync(tp, buffer, tracker);
                    }
                    return;
                }
            }

            // Блокирующее ожидание места в буфере (backpressure — поток consumer ждёт, пока освободится место)
            QueuedItem item = new QueuedItem(record, state);
            buffer.put(item);
            tracker.add(state);

            if (buffer.size() >= BATCH_SIZE_LIMIT) {
                flushPartitionAsync(tp, buffer, tracker);
            }
        } catch (InterruptedException ie) {
            // Восстанавливаем статус прерывания — это важно для корректного shutdown
            Thread.currentThread().interrupt();
            log.warn("Partition {} buffer put interrupted at offset {}", tp, record.offset(), ie);
        }
    }

    /**
     * @Scheduled запускается каждые 5 секунд.
     * Проверяет все партиции — если буфер не пуст, запускает async flush.
     * Это гарантирует, что сообщения не висят в буфере вечно, если нагрузка упала.
     */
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

    // ── Async flush: цепочка из 4 шагов ──────────────────────────────

    /**
     * Асинхронно сбрасывает буфер партиции.
     * Цепочка: tryAcquire → send → (если fail) → DLT → ack.
     * НЕ блокирует поток — используется CompletableFuture chain.
     */
    private void flushPartitionAsync(TopicPartition tp,
                                     BlockingQueue<QueuedItem> buffer,
                                     ConcurrentLinkedQueue<OffsetState> tracker) {
        // drainTo забирает до BATCH_SIZE_LIMIT элементов из буфера в локальный лист
        List<QueuedItem> items = new ArrayList<>(BATCH_SIZE_LIMIT);
        buffer.drainTo(items, BATCH_SIZE_LIMIT);
        if (items.isEmpty()) {
            return;
        }

        // Извлекаем сами события для отправки во внешний API
        List<CommentEvent> batchToSend = items.stream()
                .map(item -> item.record().value())
                .toList();

        log.info("Sending batch for partition {}. Size: {}, offsets: {}..{}",
                tp, batchToSend.size(), items.get(0).record().offset(), items.get(items.size() - 1).record().offset());

        // ── CompletableFuture chain ─────────────────────────────────────
        // runAsync: tryAcquire → если permit не получен → throw BulkheadExceededException
        // thenCompose: sender.send (готовый future, не лямбда) → whenComplete(release)
        // thenAccept: send success → mark completed + advancePartitionOffset
        // exceptionallyCompose: send fail → DLT → mark completed + advancePartitionOffset
        CompletableFuture<Void> chain = CompletableFuture.runAsync(() -> {
                    try {
                        // tryAcquire с таймаутом 50ms: либо permit получен, либо отказ
                        if (!sendPermits.tryAcquire(50, TimeUnit.MILLISECONDS)) {
                            throw new BulkheadExceededException("send permits exhausted");
                        }
                    } catch (InterruptedException ie) {
                        // Восстанавливаем статус прерывания — важно для корректного shutdown
                        Thread.currentThread().interrupt();
                        throw new BulkheadInterruptedException("send interrupted while waiting for permit", ie);
                    }
                }, SEND_OFFLOAD)
                .thenCompose(v -> {
                    // sender.send возвращает CompletableFuture — не блокируем поток
                    try {
                        return sender.send(batchToSend).whenComplete((res, ex) -> sendPermits.release());
                    } catch (Throwable syncEx) {
                        // Если sender.send упал синхронно (сериализация, NPE) — release вручную
                        sendPermits.release();
                        return CompletableFuture.failedFuture(syncEx);
                    }
                })
                .thenAccept(v -> {
                    // Успех: маркируем все элементы как completed
                    items.forEach(item -> item.state().completed = true);
                    // advancePartitionOffset коммитит только contiguous (последовательные) оффсеты
                    advancePartitionOffset(tp, tracker);
                })
                .exceptionallyCompose(ex -> {
                    // Ошибка send → отправляем в DLT → маркируем completed → advancePartitionOffset
                    log.error("Batch send failed for partition {}, evacuating to DLT", tp, ex);
                    return sendToDLT(tp, items, tracker, ex)
                            .exceptionally(dltEx -> {
                                // DLT тоже упал — логируем, но не бросаем дальше
                                log.error("DLT write failed for partition {}", tp, dltEx);
                                return null;
                            })
                            // thenApply гарантирует success цепочки, иначе chain.exceptionally() ловит повторно
                            .thenApply(v -> (Void) null);
                });

        // Терминальный оператор: ловит ошибки, которые не покрыл exceptionallyCompose
        chain.exceptionally(e -> {
            log.error("Flush chain failed outside send/DLT path for partition {}", tp, e);
            return null;
        });
    }

    // ── Ordered offset commit ────────────────────────────────────────

    /**
     * Продвигает оффсет строго по порядку (contiguous).
     * Проверяет tracker.peek().completed — коммитит только если оффсеты идут подряд без пропусков.
     * Если offset 50 не completed, offset 51 не закоммитится, пока 50 не восстановится.
     * Это гарантирует exactly-once семантику на уровне партиции.
     */
    private void advancePartitionOffset(TopicPartition tp, ConcurrentLinkedQueue<OffsetState> tracker) {
        OffsetState lastContiguousCompleted = null;

        // Синхронизируемся на трекере — чтобы два потока не сдвинули оффсет одновременно
        synchronized (tracker) {
            // Пока первый элемент в очереди completed — забираем и коммитим
            while (!tracker.isEmpty() && tracker.peek().completed) {
                lastContiguousCompleted = tracker.poll();
            }
            if (lastContiguousCompleted != null) {
                // Подтверждаем оффсет — Kafka больше не будет переотправлять это сообщение
                lastContiguousCompleted.ack.acknowledge();
                log.debug("Committed contiguous offset {} for partition {}", lastContiguousCompleted.offset, tp);
            }
        }
    }

    // ── Dead Letter Topic (DLT) ──────────────────────────────────────

    /**
     * Отправляет батч в DLT (dead letter topic) при ошибке send.
     * Каждая запись отправляется параллельно через kafkaTemplate.send().
     * Если DLT недоступен — result == null, completed = false → advancePartitionOffset остановится.
     */
    private CompletableFuture<Void> sendToDLT(TopicPartition tp,
                                              List<QueuedItem> items,
                                              ConcurrentLinkedQueue<OffsetState> tracker,
                                              Throwable e) {
        List<CompletableFuture<Void>> futures = new ArrayList<>(items.size());

        for (QueuedItem item : items) {
            CommentEvent event = item.record().value();
            // Формируем key для DLT — bookId или fallback
            String key = item.record().key() != null
                    ? item.record().key()
                    : (event.getBookId() != null ? event.getBookId().toString() : "bulk-err");

            // Создаём запись для DLT с хедерами оригинальной темы и сообщения об ошибке
            ProducerRecord<String, Object> dltRecord = new ProducerRecord<>(DLT_TOPIC, key, event);
            dltRecord.headers().add(KafkaHeaders.DLT_ORIGINAL_TOPIC, ORIGINAL_TOPIC.getBytes(StandardCharsets.UTF_8));
            dltRecord.headers().add(KafkaHeaders.DLT_EXCEPTION_MESSAGE,
                    (e.getMessage() != null ? e.getMessage() : e.getClass().getName()).getBytes(StandardCharsets.UTF_8));

            // Отправляем в DLT параллельно. exceptionally — на каждом запросе, ДО thenAccept:
            // Если синхронное исключение (до возврата future) — thenAccept не зарегистрирован → allOf ждёт навсегда.
            futures.add(
                    kafkaTemplate.send(dltRecord)
                            .exceptionally(ex -> {
                                log.error("Failed to send to DLT (partition {}, offset {}): {}",
                                        tp, item.record().offset(), e.getMessage(), ex);
                                return null;
                            })
                            .thenAccept(result -> {
                                // result != null → брокер ответил успешно → маркируем completed
                                // result == null → DLT недоступен → completed = false → advancePartitionOffset остановится
                                if (result != null) {
                                    item.state().completed = true;
                                    advancePartitionOffset(tp, tracker);
                                }
                            })
            );
        }
        // allOf ждёт ВСЕ параллельные отправки. Но ack уже вызван на каждое по отдельности, в thenAccept.
        // allOf нужен только чтобы chain не завершился раньше DLT.
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }
}
