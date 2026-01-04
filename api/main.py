from fastapi import FastAPI
from pydantic import BaseModel
import pika, json, os

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST")
QUEUE = "device-batch-queue"

app = FastAPI()

class BatchRequest(BaseModel):
    batch_id: str
    devices: list[str]

def get_channel():
    conn = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    ch = conn.channel()
    ch.queue_declare(queue=QUEUE, durable=True)
    return ch

@app.post("/enqueue")
def enqueue(batch: BatchRequest):
    ch = get_channel()
    ch.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=json.dumps(batch.dict()),
        properties=pika.BasicProperties(delivery_mode=2)
    )
    return {"status": "queued", "batch": batch.batch_id}
