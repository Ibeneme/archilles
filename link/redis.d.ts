import type { Link } from '../index.js';

/** Both are connected clients from the "redis" package. */
export function linkWithRedis(client: any, subscriber: any, channel?: string): Link;
