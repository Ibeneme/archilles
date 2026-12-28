import type { Adapter } from '../index.js';

export function meshAdapter(options: {
  port: number; host?: string; peers: string[]; secret: string;
}): Promise<Adapter & { port: number }>;
