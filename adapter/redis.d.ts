import type { Adapter } from '../index.js';

/** Both are connected clients from the "redis" package. */
export function redisAdapter(client: any, subscriber: any, channel?: string): Adapter;
