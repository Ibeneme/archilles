export interface ClientSocket {
  /** null while offline. */
  id: string | null;
  /** Returns a function that removes the handler. */
  on(name: string, handler: (data: any) => void): () => void;
  /** Returns false while offline; nothing is queued. */
  emit(name: string, data?: unknown): boolean;
  request<T = any>(name: string, data?: unknown, timeoutMs?: number): Promise<T>;
  signal(to: string, payload: unknown): void;
  close(): void;
}

export function connect(url: string, options?: { WebSocketImpl?: any }): ClientSocket;
