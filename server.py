
import asyncio
import json
import os
import secrets
import string
from http import HTTPStatus

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8765"))
MAX_PLAYERS = 8
ROOM_CODE_LENGTH = 6

rooms = {}
connections = {}


def make_room_code():
    alphabet = string.ascii_uppercase + string.digits

    while True:
        code = "".join(
            secrets.choice(alphabet)
            for _ in range(ROOM_CODE_LENGTH)
        )

        if code not in rooms:
            return code


async def send_json(websocket, data):
    await websocket.send(json.dumps(data))


async def broadcast(room_code, data, exclude=None):
    room = rooms.get(room_code)

    if not room:
        return

    message = json.dumps(data)

    targets = [
        player["socket"]
        for player in room.values()
        if player["socket"] is not exclude
    ]

    if targets:
        await asyncio.gather(
            *(socket.send(message) for socket in targets),
            return_exceptions=True
        )


async def handler(websocket):
    player_id = None
    room_code = None

    try:
        async for raw_message in websocket:
            try:
                data = json.loads(raw_message)
            except json.JSONDecodeError:
                await send_json(websocket, {
                    "type": "error",
                    "message": "Invalid JSON."
                })
                continue

            action = data.get("type")

            if action == "create":
                if room_code:
                    continue

                player_id = str(data.get("id") or secrets.token_hex(8))
                room_code = make_room_code()

                rooms[room_code] = {
                    player_id: {
                        "socket": websocket,
                        "position": None
                    }
                }

                connections[websocket] = (room_code, player_id)

                await send_json(websocket, {
                    "type": "created",
                    "room": room_code,
                    "id": player_id
                })

            elif action == "join":
                if room_code:
                    continue

                requested_room = str(
                    data.get("room", "")
                ).strip().upper()

                room = rooms.get(requested_room)

                if room is None:
                    await send_json(websocket, {
                        "type": "error",
                        "message": "Room not found."
                    })
                    continue

                if len(room) >= MAX_PLAYERS:
                    await send_json(websocket, {
                        "type": "error",
                        "message": "Room is full."
                    })
                    continue

                player_id = str(
                    data.get("id") or secrets.token_hex(8)
                )

                room_code = requested_room

                room[player_id] = {
                    "socket": websocket,
                    "position": None
                }

                connections[websocket] = (room_code, player_id)

                await send_json(websocket, {
                    "type": "joined",
                    "room": room_code,
                    "id": player_id,
                    "players": [
                        {
                            "id": pid,
                            "position": player["position"]
                        }
                        for pid, player in room.items()
                        if pid != player_id
                    ]
                })

                await broadcast(room_code, {
                    "type": "player_joined",
                    "id": player_id
                }, exclude=websocket)

            elif action == "state":
                if not room_code or not player_id:
                    continue

                room = rooms.get(room_code)

                if not room or player_id not in room:
                    continue

                position = data.get("position")

                if not isinstance(position, dict):
                    continue

                room[player_id]["position"] = position

                await broadcast(room_code, {
                    "type": "state",
                    "id": player_id,
                    "position": position
                }, exclude=websocket)

    except ConnectionClosed:
        pass

    finally:
        membership = connections.pop(websocket, None)

        if membership:
            old_room, old_player = membership
            room = rooms.get(old_room)

            if room:
                room.pop(old_player, None)

                if room:
                    await broadcast(old_room, {
                        "type": "left",
                        "id": old_player
                    })
                else:
                    rooms.pop(old_room, None)


async def main():
    async with serve(
        handler,
        HOST,
        PORT,
        process_request=health_check,
        ping_interval=20,
        ping_timeout=20,
        max_size=1024 * 64
    ):
        print("LERO Multiplayer Server")
        print(f"Listening on {HOST}:{PORT}")
        print(f"Maximum players per room: {MAX_PLAYERS}")
        await asyncio.Future()


async def health_check(connection, request):
    if request.path == "/healthz":
        return connection.respond(
            HTTPStatus.OK,
            "LERO server is healthy\n"
        )

    return None


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Server stopped.")
