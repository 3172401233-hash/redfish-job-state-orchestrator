import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { createRedfishControlServer, ControlPlane } from '../src/index.js';
import { createHarness, firmwareRequest } from '../test-support/harness.mjs';

describe('Redfish HTTP 控制面', () => {
  test('提交、查询、取消和延迟指标通过真实 HTTP 路由工作', async (t) => {
    const h = await createHarness();
    t.after(() => h.cleanup());

    const control = new ControlPlane(h.a);
    const server = createRedfishControlServer(control);
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    t.after(() => new Promise((resolve) => server.close(resolve)));

    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    const postResponse = await fetch(`${baseUrl}/redfish/v1/UpdateService/update`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'idempotency-key': 'http-idempotency-key-1',
      },
      body: JSON.stringify(firmwareRequest({ idempotencyKey: null })),
    });

    assert.equal(postResponse.status, 202);
    assert.match(postResponse.headers.get('location') ?? '', /^\/redfish\/v1\/TaskService\/Tasks\/job_/);
    const created = await postResponse.json();
    assert.equal(created.status, 'queued');
    assert.equal(created.idempotencyKey, 'http-idempotency-key-1');

    const getResponse = await fetch(`${baseUrl}${created['@odata.id']}`);
    assert.equal(getResponse.status, 200);
    const fetched = await getResponse.json();
    assert.equal(fetched.jobId, created.jobId);

    const cancelResponse = await fetch(
      `${baseUrl}/redfish/v1/TaskService/Tasks/${created.jobId}/Cancel`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ reason: 'http-test-cancel' }),
      },
    );
    assert.equal(cancelResponse.status, 200);
    const cancelled = await cancelResponse.json();
    assert.equal(cancelled.status, 'cancelling');

    const metricsResponse = await fetch(`${baseUrl}/control/metrics`);
    assert.equal(metricsResponse.status, 200);
    const report = await metricsResponse.json();
    assert.ok(report.overall.p95Ms < 500);
  });

  test('非法 JSON 返回 400 而不是让进程崩溃', async (t) => {
    const h = await createHarness();
    t.after(() => h.cleanup());
    const server = createRedfishControlServer(new ControlPlane(h.a));
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    t.after(() => new Promise((resolve) => server.close(resolve)));

    const response = await fetch(`http://127.0.0.1:${server.address().port}/redfish/v1/UpdateService/update`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{not-json',
    });
    assert.equal(response.status, 400);
    const body = await response.json();
    assert.equal(body.error.code, 'INVALID_REQUEST');
  });
});
