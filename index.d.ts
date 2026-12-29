/** Everyone in a room or area, on every linked server. */
export interface Group {
  /** JSON, or bytes: a Uint8Array or ArrayBuffer arrives as a Buffer. */
  send(name: string, data?: unknown): void;
  /** Who is here, with their `person.data`. A server that does not answer within a second is left out. */
  people(): Promise<{ id: string; data: any }[]>;
  /** How many are here. Faster than `people` for large rooms. */
  count(): Promise<number>;
  /** Disconnects them. They can join again unless `allow` refuses them. */
  remove(): void;
}

export interface Person<User = unknown> {
  readonly id: string;
  /** What `allow` returned. */
  user: User;
  /** The address they joined with. */
  readonly url: URL;
  /** Names are in lower case. */
  readonly headers: Record<string, string>;
  /** Behind a proxy this is the proxy's address. */
  readonly ip: string;
  /** Yours to fill, for example with a name. `people` returns it, also on other servers, so it must be JSON. */
  data: any;
  /** Runs when this person sends a message with this name. */
  on(name: string, handler: (data: any, reply: (value?: unknown) => void) => unknown): void;
  off(name: string, handler: (...args: any[]) => unknown): void;
  /** Runs once this person has left for good. */
  onLeave(handler: () => unknown): void;
  send(name: string, data?: unknown): void;
  /** Sends to everyone in the area except this person. */
  sendOthers(name: string, data?: unknown): void;
  /** Sends a message and waits for this person's answer. */
  ask<T = any>(name: string, data?: unknown, timeoutMs?: number): Promise<T>;
  /** Puts this person in a room. */
  enter(room: string): void;
  /** Takes this person out of a room. */
  leave(room: string): void;
  /** Everyone in the room except this person. */
  room(name: string): { send(name: string, data?: unknown): void };
  /** Disconnects this person. */
  remove(): void;
}

/** `send`, `people`, `count` and `remove` are for everyone in the area. */
export interface Area<User = unknown> extends Group {
  /** Runs for every new person. If it fails, that person is disconnected. May be called more than once. */
  onJoin(handler: (person: Person<User>) => unknown): void;
  /** Runs before `onJoin`. Return true to let the person in; anything else refuses them. */
  check(handler: (person: Person<User>) => unknown): void;
  room(name: string): Group;
}

export interface Server<User = unknown> extends Area<User> {
  readonly port: number;
  /** A separate part of your app. People choose it with the address, such as wss://example.com/admin. */
  area(path: string): Area<User>;
  /** Saves a message and sends it to everyone who follows the topic. The same id is never saved twice in a topic. */
  save(topic: string, data: unknown, id?: string): Promise<number>;
  /** This server's people and messages since it started, and how many servers are linked. */
  stats(): { people: number; received: number; sent: number; servers: number };
  /** Lets nobody new in, sends the others away spread over `ms` (default 10000), then closes. */
  shutdown(ms?: number): Promise<void>;
  close(): void;
}

/** Write your own to link servers another way. */
export interface Link {
  publish(message: string): unknown;
  subscribe(handler: (message: string) => void): unknown;
  close?(): void;
}

/** Write your own to save messages somewhere else. */
export interface Store {
  /** Must return the existing number when `id` is already in the topic. Numbers start at 1 without gaps. */
  append(topic: string, id: string, data: unknown): number | Promise<number>;
  read(topic: string, after: number, limit: number): [number, unknown][] | Promise<[number, unknown][]>;
}

export interface ServerOptions<User> {
  port?: number;
  host?: string;
  /** Who may join. Return their details, or null to refuse. Runs for every area. */
  allow?: (url: URL, request: { headers: Record<string, string>; ip: string }) => User | null | undefined | false | Promise<User | null | undefined | false>;
  /** Websites that may connect, such as "https://example.com". Needed when `allow` uses cookies. Default: all. */
  websites?: string[];
  /** Further people are turned away. Default 100000. */
  maxPeople?: number;
  /** Someone who sends faster than this is slowed down. Default 100. */
  maxMessagesPerSecond?: number;
  /** Largest message a person may send. Default 65536. */
  maxMessageBytes?: number;
  /** Someone with this many messages waiting is disconnected. Default 256. */
  maxWaiting?: number;
  /** The same in bytes. One message may always wait, however large. Default 16 MB. */
  maxWaitingBytes?: number;
  /** Time for `allow` and `check` before the person is disconnected. Default 10000. */
  allowMs?: number;
  /** How long someone who drops keeps their rooms and missed messages. Default 0, off. */
  rememberMs?: number;
  /** Makes several servers act as one. See archilles/link and archilles/link-redis. */
  link?: Link;
  /** Where to save messages. See archilles/save-file and archilles/save-redis. */
  save?: Store;
  /** Who may read or write saved messages. Default: nobody. */
  allowTopic?: (person: Person<User>, topic: string, action: 'read' | 'write') => boolean | Promise<boolean>;
}

export function startServer<User = {}>(options?: ServerOptions<User>): Promise<Server<User>>;
