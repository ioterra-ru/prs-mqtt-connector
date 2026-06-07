"""Коннектор Peresvet: приём данных от устройств по MQTT."""

from .connector import MqttConnector, main_entry

__all__ = ["MqttConnector", "main_entry"]
