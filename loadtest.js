import http from "k6/http";
import { check, sleep } from "k6";
import { Rate, Trend, Counter } from "k6/metrics";

// --- Métricas customizadas ---
const enqueueRate = new Rate("enqueue_success");
const dropRate = new Rate("enqueue_dropped");
const statsProcessed = new Counter("stats_processed");
const statsDropped = new Counter("stats_dropped");
const statsQueued = new Trend("stats_queued");

const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";

// --- Cenários ---
// 1) ramp: sobe carga progressivamente até o pico e desce
// 2) monitor: coleta stats da fila a cada 2s durante todo o teste
export const options = {
  scenarios: {
    ramp: {
      executor: "ramping-vus",
      startVUs: 0,
      stages: [
        { duration: "15s", target: 50 },   // aquecimento
        { duration: "30s", target: 200 },   // subindo
        { duration: "60s", target: 500 },   // pico sustentado
        { duration: "30s", target: 1000 },  // stress
        { duration: "15s", target: 0 },     // cooldown
      ],
      exec: "enqueue",
    },
    monitor: {
      executor: "constant-arrival-rate",
      rate: 1,
      timeUnit: "2s",
      duration: "150s",
      preAllocatedVUs: 2,
      exec: "collectStats",
    },
  },
  thresholds: {
    http_req_duration: ["p(95)<100", "p(99)<500"],
    enqueue_success: ["rate>0.95"],
  },
};

// --- Cenário: envio de requests ---
export function enqueue() {
  const res = http.post(`${BASE_URL}/v1/one-million`, null, {
    headers: { "Content-Type": "application/json" },
  });

  const accepted = res.status === 202;
  enqueueRate.add(accepted);
  dropRate.add(!accepted);
}

// --- Cenário: coleta de stats ---
let lastProcessed = 0;
let lastDropped = 0;

export function collectStats() {
  const res = http.get(`${BASE_URL}/v1/one-million/stats`, {
    tags: { name: "stats" },
  });

  if (res.status === 200) {
    const s = JSON.parse(res.body);

    // deltas desde última coleta
    const deltaProcessed = s.processed - lastProcessed;
    const deltaDropped = s.dropped - lastDropped;
    lastProcessed = s.processed;
    lastDropped = s.dropped;

    if (deltaProcessed > 0) statsProcessed.add(deltaProcessed);
    if (deltaDropped > 0) statsDropped.add(deltaDropped);
    statsQueued.add(s.queued);

    console.log(
      `[stats] partitions=${s.partitions} ` +
        `received=${s.received} enqueued=${s.enqueued} ` +
        `processed=${s.processed} dropped=${s.dropped} ` +
        `queued=${s.queued}/${s.capacityTotal} ` +
        `(Δproc=${deltaProcessed} Δdrop=${deltaDropped})`
    );
  }

  sleep(0.1);
}

export function handleSummary(data) {
  const p95 = data.metrics.http_req_duration?.values?.["p(95)"] || 0;
  const p99 = data.metrics.http_req_duration?.values?.["p(99)"] || 0;
  const totalReqs = data.metrics.http_reqs?.values?.count || 0;
  const successRate = data.metrics.enqueue_success?.values?.rate || 0;
  const queuedAvg = data.metrics.stats_queued?.values?.avg || 0;
  const queuedMax = data.metrics.stats_queued?.values?.max || 0;

  const summary = `
═══════════════════════════════════════════
  RESULTADO DO TESTE DE CARGA
═══════════════════════════════════════════
  Total requests:    ${totalReqs}
  Taxa de sucesso:   ${(successRate * 100).toFixed(2)}%
  Latência p95:      ${p95.toFixed(2)} ms
  Latência p99:      ${p99.toFixed(2)} ms
  Fila média:        ${queuedAvg.toFixed(0)} msgs
  Fila máxima:       ${queuedMax.toFixed(0)} msgs
═══════════════════════════════════════════
`;
  console.log(summary);

  // retorna o summary padrão do k6 também
  return {
    stdout: textSummary(data, { indent: "  ", enableColors: true }),
  };
}

// helper do k6 para summary padrão
import { textSummary } from "https://jslib.k6.io/k6-summary/0.0.3/index.js";
