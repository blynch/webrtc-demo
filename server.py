"""
Simple WebRTC Server (Python)
==============================
Uses:
  - aiortc  : Python WebRTC implementation
  - aiohttp : HTTP server for signaling + serving the client HTML

How it works:
  1. The browser loads client.html from this server (GET /).
  2. The browser creates an RTCPeerConnection and a DataChannel, then
     generates an SDP "offer" describing its capabilities.
  3. The browser POSTs that offer to /offer on this server.
  4. This server creates its own RTCPeerConnection, accepts the offer,
     and replies with an SDP "answer".
  5. Both sides exchange ICE candidates (embedded in the SDP here) and
     the peer connection is established.
  6. Messages sent from the browser arrive on the server's DataChannel,
     which echoes them back with a timestamp.

Run:
  pip install -r requirements.txt
  python server.py
Then open http://localhost:8080 in your browser.
"""

import asyncio
import json
import logging
from datetime import datetime

from aiohttp import web
from aiortc import RTCPeerConnection, RTCSessionDescription

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("webrtc")

# Keep track of all active peer connections so we can close them on shutdown.
peer_connections: set[RTCPeerConnection] = set()


# ---------------------------------------------------------------------------
# Signaling endpoint  –  POST /offer
# ---------------------------------------------------------------------------

async def handle_offer(request: web.Request) -> web.Response:
    """
    Receive an SDP offer from the browser, create an answer, and return it.
    This is the only signaling message needed for this demo (no trickle ICE).
    """
    params = await request.json()
    offer = RTCSessionDescription(sdp=params["sdp"], type=params["type"])
    log.info("Received offer from browser")

    pc = RTCPeerConnection()
    peer_connections.add(pc)

    # -- Connection lifecycle events ----------------------------------------

    @pc.on("connectionstatechange")
    async def on_connection_state_change():
        log.info("Connection state → %s", pc.connectionState)
        if pc.connectionState in ("failed", "closed"):
            await pc.close()
            peer_connections.discard(pc)

    # -- DataChannel events --------------------------------------------------
    # The browser creates the DataChannel, so the server receives it here.

    @pc.on("datachannel")
    def on_datachannel(channel):
        log.info("DataChannel opened: label=%r", channel.label)

        @channel.on("open")
        def on_open():
            # Send a welcome message as soon as the channel is ready.
            channel.send("Hello from the Python server! Send me a message.")

        @channel.on("message")
        def on_message(message: str):
            log.info("  browser → server: %r", message)
            reply = f"[{datetime.now().strftime('%H:%M:%S')}] Echo: {message}"
            channel.send(reply)
            log.info("  server → browser: %r", reply)

        @channel.on("close")
        def on_close():
            log.info("DataChannel closed: label=%r", channel.label)

    # -- SDP negotiation -----------------------------------------------------

    await pc.setRemoteDescription(offer)
    answer = await pc.createAnswer()
    await pc.setLocalDescription(answer)

    # Wait for ICE gathering to finish so all candidates are in the SDP.
    # This avoids the need for a separate trickle-ICE signaling round-trip.
    gather_done = asyncio.Event()

    @pc.on("icegatheringstatechange")
    def on_ice_gathering_state_change():
        if pc.iceGatheringState == "complete":
            gather_done.set()

    if pc.iceGatheringState != "complete":
        try:
            await asyncio.wait_for(gather_done.wait(), timeout=10)
        except asyncio.TimeoutError:
            log.warning("ICE gathering timed out – using partial candidates")

    log.info("Sending answer to browser")
    return web.Response(
        content_type="application/json",
        text=json.dumps(
            {
                "sdp": pc.localDescription.sdp,
                "type": pc.localDescription.type,
            }
        ),
    )


# ---------------------------------------------------------------------------
# Static file endpoint  –  GET /
# ---------------------------------------------------------------------------

async def handle_index(request: web.Request) -> web.Response:
    with open("client.html") as f:
        html = f.read()
    return web.Response(content_type="text/html", text=html)


# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------

async def on_shutdown(app: web.Application) -> None:
    log.info("Shutting down – closing %d peer connection(s)", len(peer_connections))
    await asyncio.gather(*(pc.close() for pc in peer_connections))
    peer_connections.clear()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

app = web.Application()
app.on_shutdown.append(on_shutdown)
app.router.add_get("/", handle_index)
app.router.add_post("/offer", handle_offer)

if __name__ == "__main__":
    print("WebRTC demo server starting on http://localhost:8080")
    web.run_app(app, host="0.0.0.0", port=8080, print=None)
