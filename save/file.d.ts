import type { Store } from '../index.js';

export function saveToFile(file: string): Store & { keepNewest(topic: string, keep: number): void; close(): void };
