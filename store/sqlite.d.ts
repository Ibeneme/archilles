import type { Store } from '../index.js';

export function sqliteStore(file: string): Store & { prune(stream: string, keep: number): void; close(): void };
