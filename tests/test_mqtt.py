import asyncio
import aiomqtt
from datetime import datetime

async def main():
    # Подключение к MQTT
    async with aiomqtt.Client(
                            protocol=aiomqtt.ProtocolVersion.V5,
                            hostname="localhost",
                            port=1883,
                            username="prs",
                            password="Peresvet21",
                            timeout=180,
                            keepalive=180
                        ) as client:
        await client.subscribe("MX210/MV210/GET/DI1/COUNTER")

        async for message in client.messages:
            print(f"{datetime.now()} :: t: {message.topic} :: {message.payload}")

if __name__ == "__main__":
    asyncio.run(main())