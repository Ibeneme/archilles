export interface ClientSocket {
  /** null while offline. */
  id: string | null;
  /** True when the last reconnect kept rooms and missed messages. */
  recovered: boolean;
  /** Also "connect", "disconnect", "signal" and "refused". Returns a function that removes the handler. */
  on(name: string, handler: (data: any, reply: (value?: unknown) => void) => void): () => void;
  /** Queued while offline. Returns false if the queue is full. Bytes arrive as a Uint8Array. */
  emit(name: string, data?: unknown): boolean;
  request<T = any>(name: string, data?: unknown, timeoutMs?: number): Promise<T>;
  signal(to: string, payload: unknown): void;
  /** Saved messages after number `after`, in order, then live ones. Returns a function that unsubscribes. */
  subscribe(stream: string, handler: (data: any, seq: number) => void, options?: { after?: number }): () => void;
  /** Resolves with the message number once the server has saved it. Retries until then. */
  publish(stream: string, data: unknown, options?: { id?: string }): Promise<number>;
  close(): void;
}

export interface ConnectOptions {
  WebSocketImpl?: any;
  fetchImpl?: typeof fetch;
  /** Default ['ws', 'poll']: HTTP polling is used when WebSocket is blocked. */
  transports?: ('ws' | 'poll')[];
  /** Messages kept while offline. Default 64. */
  queue?: number;
}

export function connect(url: string, options?: ConnectOptions): ClientSocket;
