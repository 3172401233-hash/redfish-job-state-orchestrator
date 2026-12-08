import { createServer } from 'node:http';
import { ValidationError } from './errors.js';

async function readJson(request) {
  let raw = '';
  for await (const chunk of request) {
    raw += chunk;
    if (raw.length > 1_048_576) {
      throw new ValidationError('请求体超过 1 MiB 限制');
    }
  }
  if (!raw.trim()) return {};
  try {
    return JSON.parse(raw);
  } catch {
    throw new ValidationError('请求体不是合法 JSON');
  }
}

function sendJson(response, statusCode, body, headers = {}) {
  const json = JSON.stringify(body);
  response.writeHead(statusCode, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(json),
    ...headers,
  });
  response.end(json);
}

function sendError(response, error) {
  const statusCode = Number.isInteger(error?.statusCode) ? error.statusCode : 500;
  sendJson(response, statusCode, {
    error: {
      code: error?.code ?? 'INTERNAL_ERROR',
      message: error?.message ?? '内部错误',
    },
  });
}

export function createRedfishControlServer(controlPlane, options = {}) {
  return createServer(async (request, response) => {
    try {
      const url = new URL(request.url ?? '/', options.baseUrl ?? 'http://localhost');
      const pathname = decodeURIComponent(url.pathname);
      const method = request.method ?? 'GET';

      if (method === 'GET' && pathname === '/healthz') {
        sendJson(response, 200, { status: 'ok' });
        return;
      }

      if (method === 'GET' && pathname === '/control/metrics') {
        sendJson(response, 200, controlPlane.latencyReport());
        return;
      }

      if (method === 'POST' && pathname === '/redfish/v1/UpdateService/update') {
        const body = await readJson(request);
        const job = await controlPlane.submitUpdate(body, request.headers);
        sendJson(response, 202, job, { Location: job['@odata.id'] });
        return;
      }

      const taskMatch = pathname.match(/^\/redfish\/v1\/TaskService\/Tasks\/([^/]+)$/);
      if (method === 'GET' && taskMatch) {
        const job = await controlPlane.getJob(taskMatch[1]);
        sendJson(response, 200, job);
        return;
      }

      const cancelMatch = pathname.match(/^\/redfish\/v1\/TaskService\/Tasks\/([^/]+)\/Cancel$/);
      if (method === 'POST' && cancelMatch) {
        const body = await readJson(request);
        const reason = body.reason ?? request.headers['x-cancel-reason'] ?? 'http-client-cancel';
        const job = await controlPlane.cancelJob(cancelMatch[1], reason);
        sendJson(response, 200, job);
        return;
      }

      sendJson(response, 404, {
        error: { code: 'NOT_FOUND', message: `未实现的路由: ${method} ${pathname}` },
      });
    } catch (error) {
      sendError(response, error);
    }
  });
}
