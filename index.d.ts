export interface Room { emit(name: string, data?: unknown): void }

export interface Socket<User = unknown> {
  readonly id: string;
  /** What `authorize` returned. */
  user: User;
  /** One handler per event; a second call replaces the first. "disconnect" runs when the client leaves. */
  on(name: string, handler: (data: any, reply: (value?: unknown) => void) => unknown): void;
  emit(name: string, data?: unknown): void;
  join(room: string): void;
  leave(room: string): void;
  /** Everyone in the room except this socket. */
  to(room: string): Room;
  disconnect(): void;
}

export interface Server<User = unknown> {
  readonly port: number;
  on(name: 'connection', handler: (socket: Socket<User>) => void): void;
  /** Everyone in the room. */
  to(room: string): Room;
  close(): void;
}

export interface ServerOptions<User> {
  port?: number;
  host?: string;
  /** A client that sends more than this is disconnected. Default 100. */
  maxMessagesPerSecond?: number;
  /** Return a falsy value to refuse the client. */
  authorize?: (url: URL) => User | null | undefined | false | Promise<User | null | undefined | false>;
}

export function createServer<User = {}>(options?: ServerOptions<User>): Promise<Server<User>>;
