export class RedfishOrchestratorError extends Error {
  constructor(message, { code = 'ORCHESTRATOR_ERROR', statusCode = 500, cause } = {}) {
    super(message, { cause });
    this.name = 'RedfishOrchestratorError';
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class ValidationError extends RedfishOrchestratorError {
  constructor(message, details) {
    super(message, { code: 'INVALID_REQUEST', statusCode: 400 });
    this.name = 'ValidationError';
    this.details = details;
  }
}

export class NotFoundError extends RedfishOrchestratorError {
  constructor(message = '资源不存在') {
    super(message, { code: 'NOT_FOUND', statusCode: 404 });
    this.name = 'NotFoundError';
  }
}

export class ConflictError extends RedfishOrchestratorError {
  constructor(message, code = 'CONFLICT') {
    super(message, { code, statusCode: 409 });
    this.name = 'ConflictError';
  }
}

export class IdempotencyConflictError extends ConflictError {
  constructor(key) {
    super(`幂等键 ${key} 已用于不同请求内容`, 'IDEMPOTENCY_KEY_CONFLICT');
    this.name = 'IdempotencyConflictError';
    this.idempotencyKey = key;
  }
}

export class InvalidTransitionError extends ConflictError {
  constructor(from, to) {
    super(`非法任务状态迁移: ${from} -> ${to}`, 'INVALID_STATE_TRANSITION');
    this.name = 'InvalidTransitionError';
    this.from = from;
    this.to = to;
  }
}

export class StaleRevisionError extends ConflictError {
  constructor(jobId, expected, actual) {
    super(`任务 ${jobId} 版本过期: expected=${expected}, actual=${actual}`, 'STALE_REVISION');
    this.name = 'StaleRevisionError';
  }
}

export class LeaseConflictError extends ConflictError {
  constructor(jobId, message = '任务租约已被其他执行器持有') {
    super(message, 'LEASE_CONFLICT');
    this.name = 'LeaseConflictError';
    this.jobId = jobId;
  }
}

export class LeaseLostError extends ConflictError {
  constructor(jobId, message = '当前执行器已失去任务租约或 fencing token') {
    super(message, 'LEASE_LOST');
    this.name = 'LeaseLostError';
    this.jobId = jobId;
  }
}

export class QuotaExceededError extends RedfishOrchestratorError {
  constructor(message = 'BMC API 配额已耗尽') {
    super(message, { code: 'BMC_QUOTA_EXCEEDED', statusCode: 429 });
    this.name = 'QuotaExceededError';
  }
}

export class BmcUnavailableError extends RedfishOrchestratorError {
  constructor(message = 'BMC 当前不可用') {
    super(message, { code: 'BMC_UNAVAILABLE', statusCode: 503 });
    this.name = 'BmcUnavailableError';
  }
}

export class StaleFencingTokenError extends ConflictError {
  constructor(resource, seenToken, rejectedToken) {
    super(`资源 ${resource} 拒绝旧 fencing token ${rejectedToken}，已接受 ${seenToken}`, 'STALE_FENCING_TOKEN');
    this.name = 'StaleFencingTokenError';
    this.resource = resource;
    this.seenToken = seenToken;
    this.rejectedToken = rejectedToken;
  }
}

export class LockTimeoutError extends RedfishOrchestratorError {
  constructor(lockPath) {
    super(`持久化锁获取超时: ${lockPath}`, { code: 'STORE_LOCK_TIMEOUT', statusCode: 503 });
    this.name = 'LockTimeoutError';
  }
}
