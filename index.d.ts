/** JSON data, or bytes: a Uint8Array or ArrayBuffer arrives as a Buffer. */
export interface Room { emit(name: string, data?: unknown): void }

/** Clients on every linked server. */
export interface Target extends Room {
  /** Who is here, with their `socket.data`. A server that does not answer within a second is left out. */
  members(): Promise<{ id: string; data: any }[]>;
  /** Faster than `members` for large rooms. */
  count(): Promise<number>;
  /** Disconnects them. JavaScript clients connect again unless `authorize` refuses them. */
  disconnect(): void;
}

export interface Socket<User = unknown> {
  readonly id: string;
  /** What `authorize` returned. */
  user: User;
  /** The URL the client connected with. */
  readonly url: URL;
  /** Names are in lower case. */
  readonly headers: Record<string, string>;
  /** Behind a proxy this is the proxy's address. */
  readonly ip: string;
  /** Yours to fill, for example with a name. `members` returns it, also on other servers, so it must be JSON. */
  data: any;
  /** Everyone in the namespace except this socket. */
  readonly broadcast: Room;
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

/** `emit`, `members`, `count` and `disconnect` are for everyone in the namespace. */
export interface Namespace<User = unknown> extends Target {
  /** May be called more than once. If the handler fails, the client is disconnected. */
  on(name: 'connection', handler: (socket: Socket<User>) => unknown): void;
  /** Runs before "connection". Return false to refuse the client. */
  use(check: (socket: Socket<User>) => unknown): void;
  /** Everyone in the room, on every linked server. */
  to(room: string): Target;
}

export interface Server<User = unknown> extends Namespace<User> {
  readonly port: number;
  /** Clients choose a namespace with the URL path, such as wss://example.com/admin. */
  of(path: string): Namespace<User>;
  /** Saves a message and sends it to subscribers. The same id is never saved twice in a stream. */
  append(stream: string, data: unknown, id?: string): Promise<number>;
  /** This server's clients and messages since it started, and how many servers are linked. */
  stats(): { clients: number; received: number; sent: number; servers: number };
  /** Takes no new clients, sends the others away spread over `ms` (default 10000), then closes. */
  shutdown(ms?: number): Promise<void>;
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
  authorize?: (url: URL, request: { headers: Record<string, string>; ip: string }) => User | null | undefined | false | Promise<User | null | undefined | false>;
  /** Websites that may connect, such as "https://example.com". Needed when `authorize` uses cookies. Default: all. */
  origins?: string[];
  /** Further clients get HTTP 503. Default 100000. */
  maxClients?: number;
  /** A client that sends faster than this is slowed down. Default 100. */
  maxMessagesPerSecond?: number;
  /** Largest message a client may send. Default 65536. */
  maxMessageBytes?: number;
  /** A client that is this many messages behind is disconnected. Default 256. */
  maxQueue?: number;
  /** The same in bytes. One message may always wait, however large. Default 16 MB. */
  maxQueueBytes?: number;
  /** Time for `authorize` and `use` checks before the client is disconnected. Default 10000. */
  authorizeMs?: number;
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
