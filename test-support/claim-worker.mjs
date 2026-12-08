import { JsonJobStore, RedfishJobOrchestrator } from '../src/index.js';

function readArgument(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index >= 0 ? process.argv[index + 1] : null;
}

const file = readArgument('file');
const jobId = readArgument('job-id');
const executorId = readArgument('executor-id');

if (!file || !jobId || !executorId) {
  throw new Error('claim-worker 需要 --file、--job-id、--executor-id');
}

const store = new JsonJobStore({ file });
const orchestrator = new RedfishJobOrchestrator({
  store,
  bmc: {},
  executorId,
  leaseTtlMs: 60_000,
});

const result = await orchestrator.claimJob(jobId);
process.stdout.write(JSON.stringify({
  outcome: result.outcome,
  executorId,
  token: result.claim?.fencingToken ?? null,
  owner: result.claim?.ownerExecutorId ?? null,
  status: result.job.status,
}));
