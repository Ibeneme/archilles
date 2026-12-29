import type { Me } from './index.js';

/** A direct link between two people who share a room. Both must call this while they are joined. */
export function startCall(me: Me, otherId: string, options?: {
  /** Who gives way when both start at once. Exactly one side must. By default the ids decide. */
  polite?: boolean;
  /** For apps outside the browser: the class that makes the direct connection. */
  Connection?: any;
  /** Servers that help people behind strict networks, with their login. */
  relays?: { urls: string | string[]; username?: string; credential?: string }[];
}): {
  /** The browser's own call object. Add your camera or microphone to it. */
  connection: any;
  /** Fast data for games or cursors. Old messages are not sent again. Both sides must call it. */
  fast(): any;
  end(): void;
};
