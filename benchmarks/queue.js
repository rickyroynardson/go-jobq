import grpc from 'k6/net/grpc';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import { fail } from 'k6';

const client = new grpc.Client();
const jobs = Number(__ENV.JOBS);
const enqueue = __ENV.PHASE === 'enqueue';
const completed = new Counter('jobs_completed');
const latency = new Trend('job_duration', true);
const methods = enqueue ? ['Enqueue'] : ['Dequeue', 'Ack'];

export const options = {
  scenarios: {
    queue: {
      executor: 'shared-iterations',
      iterations: jobs,
      vus: Number(__ENV.VUS),
      maxDuration: '10m',
    },
  },
  thresholds: {
    jobs_completed: [`count==${jobs}`],
    // Request per-method summaries without inventing a latency target.
    ...Object.fromEntries(methods.map(m => [`grpc_req_duration{method:${m}}`, []])),
  },
};

let connected = false;
function rpc(method, request) {
  const res = client.invoke(`jobq.v1.JobQueueService/${method}`, request, { timeout: '5s' });
  if (res.status !== grpc.StatusOK) fail(`${method}: gRPC status ${res.status}`);
  return res.message;
}

export default function () {
  if (!connected) {
    client.connect('127.0.0.1:9090', { plaintext: true, reflect: true });
    connected = true;
  }
  const start = Date.now();
  if (enqueue) {
    const seq = String(exec.scenario.iterationInTest);
    const res = rpc('Enqueue', { queue: 'bench', type: 'test', payload: { seq } });
    if (!res.job?.id || res.deduplicated) fail('Expected a new job');
  } else {
    const { job, claimToken } = rpc('Dequeue', { queues: ['bench'] });
    if (!job?.id || !claimToken || job.attempts !== 1) fail('Expected a first claim');
    rpc('Ack', { jobId: job.id, claimToken });
  }
  latency.add(Date.now() - start);
  completed.add(1);
}
