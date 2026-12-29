// A direct link between two people, for voice, video or fast data. Both must call this.
// Either side may start. If both do at once, the polite one gives way, so exactly one must be polite.
export function startCall(me, otherId, { polite = me.id < otherId, Connection = globalThis.RTCPeerConnection, relays } = {}) {
  if (!me.id) throw new Error('join before you start a call');
  const connection = new Connection({
    iceServers: relays ?? [{ urls: 'stun:stun.l.google.com:19302' }],
    iceCandidatePoolSize: 4,
    bundlePolicy: 'max-bundle',
  });
  let makingOffer = false, ignoreOffer = false, queue = Promise.resolve();

  connection.onicecandidate = ({ candidate }) => candidate && me.sendTo(otherId, { candidate });
  connection.onnegotiationneeded = async () => {
    try {
      makingOffer = true;
      await connection.setLocalDescription();
      me.sendTo(otherId, { description: connection.localDescription });
    } finally { makingOffer = false; }
  };
  connection.oniceconnectionstatechange = () => connection.iceConnectionState === 'failed' && connection.restartIce();

  async function handle({ description, candidate }) {
    if (description) {
      const collision = description.type === 'offer' && (makingOffer || connection.signalingState !== 'stable');
      ignoreOffer = !polite && collision;
      if (ignoreOffer) return;
      await connection.setRemoteDescription(description);
      if (description.type === 'offer') {
        await connection.setLocalDescription();
        me.sendTo(otherId, { description: connection.localDescription });
      }
    } else if (candidate) {
      try { await connection.addIceCandidate(candidate); } catch (e) { if (!ignoreOffer) throw e; }
    }
  }
  const off = me.onDirect(({ from, data }) => {
    if (from === otherId && data) queue = queue.then(() => handle(data)).catch(console.error);
  });
  // Fast, lossy channel for game state or cursors: old packets are not resent.
  const fast = () => connection.createDataChannel('fast', { ordered: false, maxRetransmits: 0, negotiated: true, id: 0 });
  return { connection, fast, end: () => { off(); connection.close(); } };
}
