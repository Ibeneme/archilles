import type { Link } from '../index.js';

export function linkServers(options: {
  port: number; host?: string; servers: string[]; secret: string;
}): Promise<Link & { port: number }>;
