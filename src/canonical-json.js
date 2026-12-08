import crypto from 'node:crypto';

export function canonicalJson(value) {
  return JSON.stringify(sortCanonical(value));
}

function sortCanonical(value) {
  if (Array.isArray(value)) {
    return value.map(sortCanonical);
  }
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(
      Object.keys(value).sort().map((key) => [key, sortCanonical(value[key])]),
    );
  }
  return value;
}

export function sha256Hex(value) {
  return crypto.createHash('sha256').update(canonicalJson(value)).digest('hex');
}

export function newId(prefix) {
  return `${prefix}_${crypto.randomUUID()}`;
}
