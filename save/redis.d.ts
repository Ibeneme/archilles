import type { Store } from '../index.js';

/** Takes a connected client from the "redis" package. */
export function saveToRedis(client: any, prefix?: string): Store;
