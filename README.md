# FastAPI + PostgreSQL + Kafka with KRaft

Сервис для обработки сообщений из Kafka с валидацией через Pydantic и сохранением в PostgreSQL.

## 🚀 Быстрый старт

### 1. Клонирование репозитория

### 2. Установка зависимостей

```bash
pip install poetry
poetry install
```

### 3. Запуск контейнеров

```bash
docker-compose up -d
```

### 4. Применение миграций (уже создана)

```bash
cd app
alembic upgrade head
```

### 5. Создание Kafka топика

```bash
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --create --topic test-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 6. Проверка топика

```bash
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### 7. Запуск сервиса

```bash
cd app
python main.py
```

## 📡 API Endpoints

### Получение сообщений

```bash
# Все сообщения
curl "http://localhost:8000/api_v1/messages"

# Только валидные сообщения
curl "http://localhost:8000/api_v1/messages?validated=true"

# Только невалидные сообщения  
curl "http://localhost:8000/api_v1/messages?validated=false"

# С ограничением количества
curl "http://localhost:8000/api_v1/messages?limit=10&validated=true"
```

## 📨 Примеры сообщений для тестирования

### Валидное сообщение

```json
{
  "id": 1,
  "active": "true",
  "recipient": "Иван Иванов",
  "temperature": "36.6",
  "description": "Тестовое сообщение",
  "tags": [
    "test",
    "kafka"
  ],
  "meta": {
    "source": "test_script",
    "priority": "high"
  },
  "message": "Привет, это тестовое сообщение!",
  "timestamp": 1696156800.0
}
```

### Невалидное сообщение

```json
{
  "id": "не_число",
  "active": "да",
  "temperature": "не_число"
}
```

## 🛠 Технологии

- **FastAPI** - современный веб-фреймворк
- **PostgreSQL** - реляционная база данных
- **Kafka with KRaft** - брокер сообщений без Zookeeper
- **Pydantic** - валидация данных
- **SQLAlchemy** - ORM
- **Alembic** - миграции базы данных
- **Docker** - контейнеризация

## 🔧 Дополнительные команды

### Создание бэкапа базы данных

```bash
docker exec -t postgres pg_dump -U postgres -F c -f /tmp/kafka_messages_backup.dump kafka_messages
docker cp postgres:/tmp/kafka_messages_backup.dump ./
```

### Автоматическая отправка тестовых сообщений

Сервис автоматически отправляет тестовые сообщения в Kafka каждые 5 минут.

### Просмотр логов

```bash
docker-compose logs -f kafka
docker-compose logs -f postgres
```

## 📝 Примечания

- Сервис автоматически запускает Kafka consumer при старте
- Сообщения валидируются с помощью Pydantic моделей
- Все сообщения (валидные и невалидные) сохраняются в базу данных
- Невалидные сообщения помечаются флагом и содержат описание ошибок