export interface Me {
  /** null while offline. */
  id: string | null;
  /** True when the last reconnect kept your rooms and missed messages. */
  remembered: boolean;
  /** Runs when you are connected, also after every reconnect. Each `on…` returns a function that removes the handler. */
  onJoin(handler: (id: string) => void): () => void;
  /** Runs when the connection drops. It reconnects on its own. */
  onDrop(handler: () => void): () => void;
  /** Runs when the server says no: to you, or to following `topic`. */
  onRefused(handler: (topic?: string) => void): () => void;
  /** Runs for `sendTo` from someone else. Calls use this too, so ignore data you do not know. */
  onDirect(handler: (message: { from: string; data: any }) => void): () => void;
  /** Runs for messages with this name. */
  on(name: string, handler: (data: any, reply: (value?: unknown) => void) => void): () => void;
  /** Waits while offline. Returns false if too many are waiting. Bytes arrive as a Uint8Array. */
  send(name: string, data?: unknown): boolean;
  /** Sends and waits for the answer. Rejects when the server's handler fails or no answer comes in time. */
  ask<T = any>(name: string, data?: unknown, timeoutMs?: number): Promise<T>;
  /** Sends JSON to one person who shares a room with you. */
  sendTo(id: string, data: unknown): void;
  /** Saved messages after number `after`, in order, then new ones. Returns a function that stops following. */
  follow(topic: string, handler: (data: any, number: number) => void, options?: { after?: number }): () => void;
  /** Resolves with the message's number once the server has saved it. Retries until then. Rejects if it is not allowed or too large. */
  save(topic: string, data: unknown, options?: { id?: string }): Promise<number>;
  /** Tries to reconnect now instead of waiting, for when you know the server is back. */
  retry(): void;
  leave(): void;
}

export interface JoinOptions {
  /** Default ['live', 'http']: when a live connection is blocked, it asks over plain HTTP instead. */
  ways?: ('live' | 'http')[];
  /** Messages kept while offline. Default 64. */
  maxWaiting?: number;
  /** Longest wait between attempts to reconnect. Default 10000. */
  maxRetryMs?: number;
  /** Replaces the browser's own connection class. */
  Connection?: any;
  fetch?: typeof fetch;
}

export function join(url: string, options?: JoinOptions): Me;
