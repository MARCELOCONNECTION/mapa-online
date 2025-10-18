import asyncio
import websockets
import json
import logging
import os  # <-- ADICIONE ESTA LINHA

logging.basicConfig(level=logging.INFO)

USER_STATE = {}
CONNECTED_CLIENTS = set()

async def broadcast(message):
    """Envia uma mensagem para todos os clientes conectados."""
    if CONNECTED_CLIENTS:
        tasks = [client.send(message) for client in CONNECTED_CLIENTS]
        await asyncio.gather(*tasks)

async def handler(websocket):
    logging.info(f"Cliente conectado: {websocket.remote_address}")
    CONNECTED_CLIENTS.add(websocket)
    current_user_id = None

    try:
        # Envia o estado inicial para o novo cliente
        init_message = json.dumps({
            "type": "init",
            "users": list(USER_STATE.values())
        })
        await websocket.send(init_message)

        async for message in websocket:
            data = json.loads(message)
            msg_type = data.get("type")

            if msg_type == "update":
                user = data["user"]
                current_user_id = user["id"]
                USER_STATE[user["id"]] = user
                await broadcast(message)

            elif msg_type == "remove":
                user_id = data["userId"]
                if user_id in USER_STATE:
                    del USER_STATE[user_id]
                    if user_id == current_user_id:
                        current_user_id = None
                    await broadcast(message)

    except websockets.exceptions.ConnectionClosed:
        logging.info(f"Cliente desconectado: {websocket.remote_address}")
    finally:
        CONNECTED_CLIENTS.discard(websocket)
        if current_user_id and current_user_id in USER_STATE:
            user_name = USER_STATE.get(current_user_id, {}).get('name', 'Usuário desconhecido')
            logging.info(f"Limpando usuário desconectado: {user_name} (ID: {current_user_id})")
            del USER_STATE[current_user_id]
            remove_message = json.dumps({
                "type": "remove",
                "userId": current_user_id
            })
            await broadcast(remove_message)

async def main():
    # --- ALTERADO PARA A NUVEM ---
    # O Render define a porta através de uma variável de ambiente
    port = int(os.environ.get('PORT', 8765))
    host = "0.0.0.0"
    
    logging.info(f"Servidor WebSocket iniciado em ws://{host}:{port}")
    async with websockets.serve(handler, host, port):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())