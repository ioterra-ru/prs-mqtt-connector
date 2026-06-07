"""
Коннектор, подписывающийся на MQTT-топики устройств и передающий данные в платформу Peresvet.

В prsJsonConfigString тега (см. message_format.rst в prs-connector-core):
- source: только способ получения данных — для данного коннектора единственное поле "topic" (MQTT-топик).
- Извлечение значения из payload выполняется выражением JSONata в prsJsonConfigString.JSONata
  (JSONata работает с JSON, строками и числами).
"""
from __future__ import annotations

import asyncio
import json
from typing import Any

from prs_connector_core import (
    BaseConnector,
    main as core_main,
    now_int,
    CN_Q_GOOD,
    CN_Q_SOURCE_ERROR,
)

def _payload_to_value(payload: bytes) -> Any:
    """
    Преобразует тело MQTT-сообщения в значение для базового класса.
    Базовый класс применит к нему JSONata из конфига тега и приведёт тип по prsValueTypeCode.
    """
    try:
        text = payload.decode("utf-8").strip()
    except Exception:
        return None
    if not text:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


class MqttConnector(BaseConnector):
    """
    Коннектор, получающий данные по подписке на MQTT-топики устройств.
    Не опрашивает источник периодически — реагирует на входящие сообщения.
    """

    def __init__(self, config_file: str = "config.json") -> None:
        super().__init__(config_file=config_file)
        # Топики устройств, на которые подписаны; при изменении тегов обновляем подписки
        self._device_topics: set[str] = set()
        # маппинг MQTT topic -> tag_id (один топик — один тег)
        self._topic_to_tag_id: dict[str, str] = {}

    def _build_topic_to_tag(self) -> dict[str, str]:
        """Актуальный маппинг топик -> tag_id из конфига тегов."""
        mapping: dict[str, str] = {}
        for tag_id, attrs in self._config_from_platfrom.tags.items():
            if not getattr(attrs, "prsActive", True):
                continue
            source = getattr(attrs.prsJsonConfigString, "source", None) or {}
            if not isinstance(source, dict):
                continue
            topic = source.get("topic") or source.get("Topic")
            if topic:
                mapping[str(topic).strip()] = tag_id
        return mapping

    async def _subscribe_client(self) -> None:
        """Подписаться на топики устройств по конфигу тегов; отписаться от лишних."""
        if not self._mqtt_client:
            return
        new_mapping = self._build_topic_to_tag()
        new_topics = set(new_mapping.keys())
        to_subscribe = new_topics - self._device_topics
        self._device_topics = new_topics
        self._topic_to_tag_id = new_mapping

        for topic in to_subscribe:
            try:
                await self._mqtt_client.subscribe(topic)
                self._logger.info("Подписка на топик устройств: %s -> тег %s", topic, new_mapping.get(topic))
            except Exception as ex:
                self._logger.error("Ошибка подписки на топик %s: %s", topic, ex)

    async def _read_tags(self) -> None:
        """Для MQTT-коннектора чтение идёт по подписке; задача просто не завершается."""
        while not self._canceled:
            await asyncio.sleep(3600)

    async def _get_full_configuration_from_platform(self, mes: dict) -> None:
        await super()._get_full_configuration_from_platform(mes)
        await self._subscribe_client()

    async def _tags_add_or_changed(self, mes: dict, full_list: bool = False) -> None:
        await super()._tags_add_or_changed(mes, full_list=full_list)
        await self._subscribe_client()

    async def _tags_deleted(self, mes: dict) -> None:
        await super()._tags_deleted(mes)
        await self._subscribe_client()

    def _is_platform_topic(self, topic: str) -> bool:
        """Подписка на оба варианта (слэш и точка). Брокер при доставке из AMQP может использовать любой."""
        return topic == self._mqtt_topic_messages_from_platform

    async def _process_message(self, message) -> None :
        """Обработка сообщения из топика устройства: payload -> значение, далее базовый класс применит JSONata и тип."""
        topic = getattr(message, "topic", None) or ""
        payload = getattr(message, "payload", b"") or b""

        tag_id = self._topic_to_tag_id.get(str(topic))

        self._logger.debug(f"Process message. Topic: {topic} :: tagId: {tag_id} :: Payload: {payload}.")

        if not tag_id:
            return
        if tag_id not in self._tag_cache:
            return
        try:
            value = _payload_to_value(payload)
        except Exception as ex:
            self._logger.warning("Ошибка разбора сообщения из топика %s: %s", topic, ex)
            value = None
        ts_us = now_int()
        quality = CN_Q_GOOD if value is not None else CN_Q_SOURCE_ERROR
        data = {
            "data": [
                {
                    "tagId": tag_id,
                    "data": [[ts_us, value, quality]],
                }
            ],
        }
        try:
            self._data_queue.put_nowait(data)
        except asyncio.QueueFull:
            self._logger.warning("Очередь данных переполнена, сообщение по топику %s пропущено.", topic)

def main_entry() -> None:
    """Точка входа для консольной команды."""
    core_main(MqttConnector)


if __name__ == "__main__":
    main_entry()
