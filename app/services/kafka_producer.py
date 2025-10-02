import asyncio
import json
import logging
from datetime import datetime
from aiokafka import AIOKafkaProducer
from core.config import settings

logger = logging.getLogger(__name__)


class KafkaProducerService:
    def __init__(self):
        self.producer = None
        self.running = False
        self.message_counter = 0

    async def create_producer(self):
        """Создание Kafka producer"""
        try:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=settings.kafka.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                request_timeout_ms=30000,
            )
            await self.producer.start()
            logger.info("Kafka producer создан успешно")
        except Exception as e:
            logger.error(f"🔴 Ошибка создания Kafka producer: {e}")
            raise

    def generate_test_message(self):
        """Генерация тестового сообщения"""
        self.message_counter += 1

        valid_message = {
            "id": self.message_counter,
            "active": True,
            "recipient": "Test User",
            "temperature": 36.6,
            "description": f"Тестовое сообщение #{self.message_counter}",
            "tags": ["test", "auto-generated", f"msg-{self.message_counter}"],
            "meta": {
                "source": "kafka-producer-service",
                "priority": "normal"
            },
            "message": f"Это автоматически сгенерированное тестовое сообщение #{self.message_counter}",
            "timestamp": datetime.now().timestamp()
        }

        if self.message_counter % 3 == 0:
            invalid_message = valid_message.copy()
            invalid_message["id"] = "not_a_number"
            invalid_message["temperature"] = "not_a_float"
            return invalid_message

        return valid_message

    async def send_message(self, message: dict):
        """Отправка сообщения в Kafka"""
        try:
            await self.producer.send_and_wait(
                settings.kafka.topic,
                message
            )
            logger.info(f"Сообщение отправлено: ID={message.get('id', 'N/A')}")
            return True
        except Exception as e:
            logger.error(f"🔴 Ошибка отправки сообщения: {e}")
            return False

    async def start_periodic_sending(self):
        """Запуск периодической отправки сообщений"""
        await self.create_producer()
        self.running = True

        logger.info("Kafka producer запущен, начинаю отправку сообщений каждые 5 минут")
        while self.running:
            try:
                message = self.generate_test_message()
                await self.send_message(message)

                logger.info("Ожидаю 5 минут до следующей отправки...")
                for i in range(300):
                    if not self.running:
                        break
                    await asyncio.sleep(1)

            except Exception as e:
                logger.error(f"🔴 Ошибка в периодической отправке: {e}")
                if self.running:
                    await asyncio.sleep(30)

    async def send_immediate_test_message(self):
        """Немедленная отправка тестового сообщения (для ручного тестирования)"""
        if not self.producer:
            await self.create_producer()

        message = self.generate_test_message()
        return await self.send_message(message)

    async def start(self):
        """Запуск producer в фоновой задаче"""
        asyncio.create_task(self.start_periodic_sending())
        logger.info("🟢 KafkaProducerService запущен в фоновой задаче")

    async def stop(self):
        """Остановка producer"""
        self.running = False
        if self.producer:
            await self.producer.stop()
            logger.info("🛑 Kafka producer остановлен")

    async def get_status(self):
        """Получение статуса producer"""
        return {
            "running": self.running,
            "messages_sent": self.message_counter,
            "producer_ready": self.producer is not None
        }


kafka_producer = KafkaProducerService()
