# 1milion

Aplicação Spring Boot 4.0.4 (Java 25) para testes de throughput com processamento assíncrono particionado, virtual thread e suporte a GraalVM native image.

## Build & Run

```bash
# Build
./gradlew build

# Run (JVM)
./gradlew bootRun

# Run (native)
./gradlew nativeCompile
./run-native-clean.sh

# Testes
./gradlew test
./gradlew nativeTest
```

## Load Test

```bash
# k6
k6 run loadtest.js

# Apache Bench
ab -n 1000000 -c 100 -p /dev/null -T "application/json" http://localhost:8080/v1/one-million
```

## Endpoints

| Metodo  | Path                    | Descricao                                                           |
|---------|-------------------------|---------------------------------------------------------------------|
| POST    | `/v1/one-million`       | Enfileira uma mensagem para processamento                           |
| GET     | `/v1/one-million/stats` | Retorna metricas das filas (received, enqueued, processed, dropped) |
| GET     | `/api/todos`            | Proxy para JSONPlaceholder (demonstracao de HTTP interfaces)        |

## Arquitetura da OneMillionService

Sistema **produtor-consumidor particionado** com backpressure. Implementa `SmartLifecycle` do Spring, tendo seu ciclo de vida (start/stop) gerenciado automaticamente pelo ApplicationContext.

### Visão geral do fluxo

```
HTTP Request (thread do Tomcat)
    |
    v
enqueue(key, payload)
    |
    v
partition(key) --> seleciona fila pelo hash da key
    |
    v
queue[idx].offer(msg) -- non-blocking
    |
    +--> sucesso: enqueued++, retorna 202
    +--> fila cheia: dropped++, lanca QueueSaturatedException

---

Worker virtual thread (1 por particao)
    |
    v
poll(200ms) -- espera pela primeira mensagem
    |
    v
drainTo(batch, 256) -- drena ate 256 msgs com 1 lock
    |
    v
processMessage() para cada msg do batch
    |
    v
processed++ / failures++
```

### Configuração e constantes

```java
private final int partitions = Math.max(1, Runtime.getRuntime().availableProcessors());
private final int capacityPerPartition = 50_000;
private final Duration enqueueTimeout = Duration.ZERO;
```

- **`partitions`** = numero de cores da maquina. Cada partição tem sua propria fila e seu próprio worker. Isso elimina contenção entre consumidores -- cada worker le exclusivamente da sua fila.
- **`capacityPerPartition = 50_000`** -- capacidade total do sistema = `cores x 50k`. Num Mac M1 (8 cores) = 400k mensagens em buffer.
- **`enqueueTimeout = ZERO`** -- o `offer()` e non-blocking. Se a fila está cheia, retorna `false` imediatamente sem suspender a thread do request.

**Tradeoff**: partições fixas no número de cores e ótimo para CPU-bound. Se o `processMessage` fosse I/O-bound (chamada HTTP, banco), você teria workers ociosos esperando I/O enquanto a fila enche. Nesse caso, ter mais workers que cores seria melhor.

### Contadores com LongAdder

```java
private final LongAdder received = new LongAdder();
private final LongAdder enqueued = new LongAdder();
private final LongAdder dropped  = new LongAdder();
private final LongAdder processed = new LongAdder();
private final LongAdder failures = new LongAdder();
```

**Por que `LongAdder` e nao `AtomicLong`?** O `AtomicLong` usa um único CAS (compare-and-swap) sobre uma variável. Sob alta contenção (100+ threads fazendo increment), ha muito retry no CAS -- false sharing e spinning constante.

O `LongAdder` mantém um array de **cells striped** (uma cell por thread/grupo). Cada thread incrementa sua cell local sem competir. O `sum()` soma tudo, mas so e chamado no endpoint `/stats`, que e raro.

**Tradeoff**: `sum()` nao e atômico -- ele itera sobre as cells. Dois contadores lidos em sequencia podem refletir instantes ligeiramente diferentes. Para stats de monitoramento e aceitável; para contabilidade financeira, nao.

### volatile boolean running

```java
private volatile boolean running = false;
```

Garante **visibilidade** entre a thread que chama `stop()` e os workers que leem `running` no loop. Sem `volatile`, o JIT poderia cachear o valor num registrador e o worker nunca veria a mudanca.

**Tradeoff**: `volatile` impõe uma memory barrier a cada leitura. Aqui e OK porque o check acontece uma vez por iteração do loop (a cada 200ms no pior caso), nao no hot path do enqueue.

### Exceção singleton sem stack trace

```java
public static class QueueSaturatedException extends RuntimeException {
    private static final QueueSaturatedException INSTANCE = new QueueSaturatedException();

    private QueueSaturatedException() {
        super("Queue saturated", null, true, false); // writableStackTrace = false
    }
}
```

O 4⁠º parâmetro (`false`) desabilita `fillInStackTrace()`. Gerar stack trace e extremamente caro -- faz native call para caminhar o stack da JVM, aloca arrays, resolve nomes de classe. Sob saturação (milhares de drops/segundo), isso mataria o throughput.

O singleton evita alocação de objeto. Como não tem stack trace, e seguro compartilhar -- não carrega contexto de nenhuma thread especifica.

**Tradeoff**: ao debugar, você não tera stack trace nos logs para essa exceção. Se precisar diagnosticar de onde vem o drop, tera que depender dos contadores/stats.

### enqueue() -- o hot path do produtor

```java
public void enqueue(String key, String payload) {
    received.increment();
    int idx = partition(key);
    BlockingQueue<Message> q = queues.get(idx);
    boolean ok = q.offer(new Message(key, payload, System.nanoTime()));
    if (!ok) {
        dropped.increment();
        throw QueueSaturatedException.instance();
    }
    enqueued.increment();
}
```

**Particionamento**: `(key.hashCode() & 0x7fffffff) % partitions`. O `& 0x7fffffff` limpa o bit de sinal para evitar índice negativo. Mensagens com a mesma `key` vao sempre para a mesma fila -- garante **ordenação por key** (como Kafka).

**O `offer()` non-blocking**: internamente o `ArrayBlockingQueue.offer()` faz:
1. Adquire o `ReentrantLock`
2. Verifica se `count < capacity`
3. Se sim, insere no array circular e sinaliza a `Condition notEmpty`
4. Libera o lock

É uma operação O(1), mas o lock é o gargalo. Com 100 threads de request tentando inserir na mesma fila, ha contenção no lock. E por isso que o particionamento existe -- distribui a contenção entre N locks.

### consumeLoop() -- o consumidor com batch drain

```java
private void consumeLoop(int part) {
    final BlockingQueue<Message> q = queues.get(part);
    final List<Message> batch = new ArrayList<>(DRAIN_BATCH);

    while (running || !q.isEmpty()) {
        Message first = q.poll(200, TimeUnit.MILLISECONDS);
        if (first == null) continue;

        batch.add(first);
        q.drainTo(batch, DRAIN_BATCH - 1);

        for (Message message : batch) {
            processMessage(message);
            processed.increment();
        }
        batch.clear();
    }
}
```

**Estrategia em duas fases:**
1. **`poll(200ms)`** -- bloqueia ate ter pelo menos 1 mensagem (ou timeout). A thread virtual e desmontada (unmounted) do carrier thread durante o wait, então não consome recurso de OS.
2. **`drainTo(batch, 255)`** -- pega tudo que estiver disponível de uma vez, com **uma unica aquisição de lock**. Em vez de N lock/unlock para N mensagens, faz 1 lock/unlock para até 256.

**O loop `while (running || !q.isEmpty())`**: o `||` garante que ao parar (`running = false`), o worker ainda drena mensagens remanescentes antes de encerrar. Graceful shutdown.

**Tradeoff do batch size (256)**:
- Muito grande: latência maior (uma mensagem pode esperar as outras 255 serem processadas antes do proximo batch)
- Muito pequeno: mais aquisições de lock
- 256 e um bom equilíbrio para throughput puro

### start() – lifecycle do Spring

```java
Thread t = Thread.ofVirtual()
        .name("one-million-worker-" + part)
        .start(() -> consumeLoop(part));
```

**Virtual threads**: são multiplexadas sobre um pool de carrier threads (ForkJoinPool). Quando o worker faz `q.poll(200ms)`, ele **não bloqueia uma thread de OS** -- o scheduler da JVM faz unmount e reutiliza o carrier.

**Tradeoff**: para CPU-bound puro (sem I/O), virtual threads não oferecem vantagem sobre platform threads. O beneficio aparece quando `processMessage` faz I/O. Com o body vazio atual, platform threads teriam performance idêntica.

### stop() -- shutdown

```java
running = false;
for (Thread t : workers) t.interrupt();
```

Seta `running = false` e interrompe os workers. O `interrupt()` desbloqueia quem está no `poll(200ms)`, fazendo lançar `InterruptedException`. O consumeLoop captura, verifica `!running`, e sai do loop.

**Tradeoff**: não faz `join()` nos workers. O `stop()` retorna imediatamente sem garantir que os workers terminaram. Se o Spring destruir o bean enquanto os workers ainda drenam, pode haver race condition. Para producao, um `stop()` com `join()` + timeout seria mais seguro.

### stats() -- observabilidade

```java
public Map<String, Object> stats() {
    long qSize = queues.stream().mapToLong(BlockingQueue::size).sum();
    ...
}
```

**Não é thread-safe atomicamente**: leitura de cada fila e feita sequencialmente. Entre ler fila 0 e fila 7, mensagens podem ter sido processadas. Os `LongAdder.sum()` também não são sincronizados entre si. E um **snapshot aproximado**, suficiente para monitoramento.

## Resumo dos tradeoffs

| Decisao                             | Beneficio                        | Custo                                 |
|-------------------------------------|----------------------------------|---------------------------------------|
| Particoes = num de cores            | Distribui contenção de lock      | Key fixa = 1 particao usada           |
| `LongAdder`                         | Increment sem contenção          | `sum()` nao e atomico                 |
| `volatile running`                  | Visibilidade sem lock            | Memory barrier a cada leitura no loop |
| Exception singleton sem stack trace | Zero alocacao sob saturacao      | Sem stack trace para debug            |
| `offer()` non-blocking              | Thread do request nunca bloqueia | Drop imediato sob pico (sem retry)    |
| Batch `drainTo(256)`                | 1 lock para N mensagens          | Latencia proporcional ao batch        |
| Virtual threads                     | Unmount no `poll()`              | Sem ganho real para CPU-bound puro    |
| `stop()` sem `join()`               | Shutdown rapido                  | Workers podem não ter terminado       |
