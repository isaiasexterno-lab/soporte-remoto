import asyncio
import http
import json
import os
import signal
from websockets.asyncio.server import serve

# Salas activas: { id_sesion: {"host": ws, "pin": "123456", "viewer": ws_o_None} }
ROOMS = {}

def health_check(connection, request):
    # Responde OK a las verificaciones HTTP de Render
    if request.path == "/healthz" or request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(http.HTTPStatus.OK, "Servidor Puente Activo\n")

async def handler(websocket):
    role = None
    room_id = None
    try:
        # Primer mensaje obligatorio: registro de host o conexión de técnico
        raw = await asyncio.wait_for(websocket.recv(), timeout=15)
        data = json.loads(raw)
        role = data.get("role")
        room_id = str(data.get("id", "")).strip()
        pin = str(data.get("pin", "")).strip()

        if role == "host":
            ROOMS[room_id] = {"host": websocket, "pin": pin, "viewer": None}
            await websocket.send(json.dumps({"type": "registered", "id": room_id}))

            async for message in websocket:
                room = ROOMS.get(room_id)
                if room and room["viewer"]:
                    try:
                        await room["viewer"].send(message)
                    except Exception:
                        pass

        elif role == "viewer":
            room = ROOMS.get(room_id)
            if not room or room["pin"] != pin:
                await websocket.send(json.dumps({"type": "error", "msg": "ID no encontrado o PIN incorrecto."}))
                return

            if room["viewer"] is not None:
                await websocket.send(json.dumps({"type": "error", "msg": "Ya hay un técnico conectado a este ID."}))
                return

            room["viewer"] = websocket
            await websocket.send(json.dumps({"type": "auth_ok"}))
            await room["host"].send(json.dumps({"type": "viewer_joined"}))

            async for message in websocket:
                if room_id in ROOMS and ROOMS[room_id]["host"]:
                    try:
                        await ROOMS[room_id]["host"].send(message)
                    except Exception:
                        pass
    except Exception:
        pass
    finally:
        if role == "host" and room_id in ROOMS:
            viewer = ROOMS[room_id].get("viewer")
            if viewer:
                try:
                    await viewer.send(json.dumps({"type": "host_left"}))
                except Exception:
                    pass
            ROOMS.pop(room_id, None)
        elif role == "viewer" and room_id in ROOMS:
            if ROOMS[room_id].get("viewer") == websocket:
                ROOMS[room_id]["viewer"] = None
                try:
                    await ROOMS[room_id]["host"].send(json.dumps({"type": "viewer_left"}))
                except Exception:
                    pass

async def main():
    port = int(os.environ.get("PORT", "8765"))
    async with serve(handler, "0.0.0.0", port, process_request=health_check, max_size=10_000_000, ping_interval=20, ping_timeout=20) as server:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, server.close)
            except NotImplementedError:
                pass
        await server.wait_closed()

if __name__ == "__main__":
    asyncio.run(main())