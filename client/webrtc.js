// "Perfect negotiation": either side may start. Exactly one side must be polite.
export function createPeer(socket, otherId, { polite, RTC = globalThis.RTCPeerConnection, iceServers }) {
  const pc = new RTC({
    iceServers: iceServers ?? [{ urls: 'stun:stun.l.google.com:19302' }],
    iceCandidatePoolSize: 4,
    bundlePolicy: 'max-bundle',
  });
  let makingOffer = false, ignoreOffer = false, queue = Promise.resolve();

  pc.onicecandidate = ({ candidate }) => candidate && socket.signal(otherId, { candidate });
  pc.onnegotiationneeded = async () => {
    try {
      makingOffer = true;
      await pc.setLocalDescription();
      socket.signal(otherId, { description: pc.localDescription });
    } finally { makingOffer = false; }
  };
  pc.oniceconnectionstatechange = () => pc.iceConnectionState === 'failed' && pc.restartIce();

  async function handle({ description, candidate }) {
    if (description) {
      const collision = description.type === 'offer' && (makingOffer || pc.signalingState !== 'stable');
      ignoreOffer = !polite && collision;
      if (ignoreOffer) return;
      await pc.setRemoteDescription(description);
      if (description.type === 'offer') {
        await pc.setLocalDescription();
        socket.signal(otherId, { description: pc.localDescription });
      }
    } else if (candidate) {
      try { await pc.addIceCandidate(candidate); } catch (e) { if (!ignoreOffer) throw e; }
    }
  }
  const off = socket.on('signal', ({ from, payload }) => {
    if (from === otherId) queue = queue.then(() => handle(payload)).catch(console.error);
  });
  // Fast, lossy channel for game state or cursors: old packets are not resent.
  const fast = () => pc.createDataChannel('fast', { ordered: false, maxRetransmits: 0, negotiated: true, id: 0 });
  return { pc, fast, close: () => { off(); pc.close(); } };
}
