import type { ClientSocket } from './index.js';

export function createPeer(
  socket: ClientSocket,
  otherId: string,
  options: { polite: boolean; RTC?: any; iceServers?: RTCIceServer[] },
): { pc: RTCPeerConnection; fast(): RTCDataChannel; close(): void };
