package santannaf.demo.onemilion.services;

import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

@Service
public class OneMillionService implements SmartLifecycle {
    private final int partitions = Math.max(1, Runtime.getRuntime().availableProcessors());
    private final int capacityPerPartition = 50_000;
    private final Duration enqueueTimeout = Duration.ZERO; // non-blocking offer para máximo throughput

    // ====== Infra ======
    private final List<BlockingQueue<Message>> queues = new ArrayList<>();
    private final List<Thread> workers = new ArrayList<>();

    private final LongAdder received = new LongAdder();
    private final LongAdder enqueued = new LongAdder();
    private final LongAdder dropped = new LongAdder();
    private final LongAdder processed = new LongAdder();
    private final LongAdder failures = new LongAdder();

    private volatile boolean running = false;

    public record Message(String key, String payload, long tsNanos) {
    }

    public static class QueueSaturatedException extends RuntimeException {
        private static final QueueSaturatedException INSTANCE = new QueueSaturatedException();

        private QueueSaturatedException() {
            super("Queue saturated", null, true, false); // sem stack trace
        }

        public static QueueSaturatedException instance() {
            return INSTANCE;
        }
    }

    public void enqueue(String key, String payload) {
        received.increment();

        int idx = partition(key);
        BlockingQueue<Message> q = queues.get(idx);

        boolean ok;
        try {
            if (enqueueTimeout.isZero()) {
                ok = q.offer(new Message(key, payload, System.nanoTime())); // non-blocking
            } else {
                ok = q.offer(new Message(key, payload, System.nanoTime()), enqueueTimeout.toMillis(), TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            ok = false;
        }

        if (!ok) {
            dropped.increment();
            throw QueueSaturatedException.instance();
        }
        enqueued.increment();
    }

    private int partition(String key) {
        if (key == null) return 0;
        return (key.hashCode() & 0x7fffffff) % partitions;
    }

    private static final int DRAIN_BATCH = 256;

    private void consumeLoop(int part) {
        final BlockingQueue<Message> q = queues.get(part);
        final List<Message> batch = new ArrayList<>(DRAIN_BATCH);

        while (running || !q.isEmpty()) {
            try {
                // espera pela primeira mensagem
                Message first = q.poll(200, TimeUnit.MILLISECONDS);
                if (first == null) continue;

                batch.add(first);
                // drena mais mensagens disponíveis sem bloquear (1 lock acquisition)
                q.drainTo(batch, DRAIN_BATCH - 1);

                for (Message message : batch) {
                    try {
                        processMessage(message);
                        processed.increment();
                    } catch (Exception e) {
                        failures.increment();
                    }
                }
                batch.clear();
            } catch (InterruptedException ie) {
                if (!running) break;
                Thread.currentThread().interrupt();
            }
        }
    }

    private void processMessage(Message ignored) {
        // coloque sua lógica de negócio aqui.
        // ex: simular I/O leve
        // Thread.onSpinWait();
    }

    @Override
    public void start() {
        if (running) return;
        running = true;

        queues.clear();
        for (int i = 0; i < partitions; i++) {
            queues.add(new ArrayBlockingQueue<>(capacityPerPartition));
        }

        workers.clear();
        for (int i = 0; i < partitions; i++) {
            final int part = i;
            Thread t = Thread.ofVirtual()
                    .name("one-million-worker-" + part)
                    .start(() -> consumeLoop(part));
            workers.add(t);
        }
    }

    @Override
    public void stop() {
        running = false;
        for (Thread t : workers) t.interrupt();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public Map<String, Object> stats() {
        long qSize = queues.stream().mapToLong(BlockingQueue::size).sum();
        long qCap = (long) capacityPerPartition * partitions;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("partitions", partitions);
        m.put("capacityTotal", qCap);
        m.put("queued", qSize);
        m.put("received", received.sum());
        m.put("enqueued", enqueued.sum());
        m.put("dropped", dropped.sum());
        m.put("processed", processed.sum());
        m.put("failures", failures.sum());
        return m;
    }
}
