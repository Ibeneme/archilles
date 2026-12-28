/** JSON data, or bytes: a Uint8Array or ArrayBuffer arrives as a Buffer. */
export interface Room { emit(name: string, data?: unknown): void }

export interface Socket<User = unknown> {
  readonly id: string;
  /** What `authorize` returned. */
  user: User;
  /** The URL the client connected with. */
  readonly url: URL;
  /** "disconnect" runs when the session has ended for good. */
  on(name: string, handler: (data: any, reply: (value?: unknown) => void) => unknown): void;
  off(name: string, handler: (...args: any[]) => unknown): void;
  emit(name: string, data?: unknown): void;
  /** Sends an event and waits for the client's reply. */
  request<T = any>(name: string, data?: unknown, timeoutMs?: number): Promise<T>;
  join(room: string): void;
  leave(room: string): void;
  /** Everyone in the room except this socket. */
  to(room: string): Room;
  disconnect(): void;
}

export interface Namespace<User = unknown> {
  on(name: 'connection', handler: (socket: Socket<User>) => void): void;
  /** Runs before "connection". Return false to refuse the client. */
  use(check: (socket: Socket<User>) => unknown): void;
  /** Everyone in the room, on every linked server. */
  to(room: string): Room;
}

export interface Server<User = unknown> extends Namespace<User> {
  readonly port: number;
  /** Clients choose a namespace with the URL path, such as wss://example.com/admin. */
  of(path: string): Namespace<User>;
  /** Saves a message and sends it to subscribers. The same id is never saved twice in a stream. */
  append(stream: string, data: unknown, id?: string): Promise<number>;
  close(): void;
}

export interface Adapter {
  publish(message: string): unknown;
  subscribe(handler: (message: string) => void): unknown;
  close?(): void;
}

export interface Store {
  /** Must return the existing number when `id` is already in the stream. Numbers start at 1 without gaps. */
  append(stream: string, id: string, data: unknown): number | Promise<number>;
  read(stream: string, after: number, limit: number): [number, unknown][] | Promise<[number, unknown][]>;
}

export interface ServerOptions<User> {
  port?: number;
  host?: string;
  /** Return a falsy value to refuse the client. Runs for every namespace. */
  authorize?: (url: URL) => User | null | undefined | false | Promise<User | null | undefined | false>;
  /** A client that sends more than this is disconnected. Default 100. */
  maxMessagesPerSecond?: number;
  /** Largest message a client may send. Default 65536. */
  maxMessageBytes?: number;
  /** A client with more messages than this waiting is disconnected. Default 256. */
  maxQueue?: number;
  /** How long a dropped client keeps its rooms and missed messages. Default 0, off. */
  recoverMs?: number;
  /** Links several servers. See archilles/mesh and archilles/redis-adapter. */
  adapter?: Adapter;
  /** Saves messages. See archilles/sqlite-store and archilles/redis-store. */
  store?: Store;
  /** Who may use a stream of saved messages. Default: nobody. */
  authorizeStream?: (socket: Socket<User>, stream: string, action: 'read' | 'write') => boolean | Promise<boolean>;
}

export function createServer<User = {}>(options?: ServerOptions<User>): Promise<Server<User>>;
