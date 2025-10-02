from contextlib import asynccontextmanager
import uvicorn
import logging
from fastapi import FastAPI
from api import router as api_router
from core import settings
from core.models.db_helper import db_helper
from fastapi.responses import ORJSONResponse
from services.kafka_consumer import kafka_consumer
from services.kafka_producer import kafka_producer

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s.%(msecs)03d] %(module)10s:%(lineno)-3d %(levelname)-7s - %(message)s",
)
logger = logging.getLogger(__name__)


# todo: [сделать консьюмера, сделать ридми, закомитить на гитхаб]
@asynccontextmanager
async def lifespan(life_app: FastAPI):
    logger.info("Запуск KafkaConsumer, KafkaProducer")
    await kafka_consumer.start()
    await kafka_producer.start()
    yield
    logger.info("Остановка KafkaConsumer, KafkaProducer")
    await db_helper.dispose()
    await kafka_producer.stop()
    await kafka_consumer.stop()


app = FastAPI(
    default_response_class=ORJSONResponse,
    lifespan=lifespan
)
app.include_router(
    api_router,
    prefix=settings.api.prefix,
)


@app.get("/")
async def root():
    return {"message": "Kafka Message Processing Service is running"}


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host=settings.run.host,
        port=settings.run.port,
        reload=True)
