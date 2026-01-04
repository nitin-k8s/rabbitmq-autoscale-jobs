import pika, json, time, os
from concurrent.futures import ProcessPoolExecutor, as_completed

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST")
QUEUE = "device-batch-queue"

MAX_BATCHES = int(os.getenv("MAX_BATCHES_PER_POD", "4"))
CPU_WORKERS = int(os.getenv("CPU_WORKERS", "4"))
IDLE_SLEEP = int(os.getenv("IDLE_SLEEP_SECONDS", "5"))

def compute_drift(batch):
    # CPU-intensive work (config parsing, diff, rules)
    time.sleep(10)   # simulate heavy compute
    return {
        "batch_id": batch["batch_id"],
        "device_count": len(batch["devices"]),
        "status": "done"
    }

def main():
    conn = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    ch = conn.channel()
    ch.queue_declare(queue=QUEUE, durable=True)

    print("Worker started (CPU-bound, ProcessPool)")

    while True:
        messages = []
        for _ in range(MAX_BATCHES):
            method, _, body = ch.basic_get(queue=QUEUE)
            if not method:
                break
            messages.append((method.delivery_tag, json.loads(body)))

        if not messages:
            time.sleep(IDLE_SLEEP)
            continue

        with ProcessPoolExecutor(max_workers=CPU_WORKERS) as pool:
            futures = {
                pool.submit(compute_drift, batch): tag
                for tag, batch in messages
            }

            for f in as_completed(futures):
                tag = futures[f]
                try:
                    result = f.result()
                    print(
                        f"[DONE] Batch {result['batch_id']} "
                        f"({result['device_count']} devices)",
                        flush=True
                    )                    
                    ch.basic_ack(tag)
                except Exception as e:
                    print(f"[ERROR] Batch failed: {e}", flush=True)
                    ch.basic_nack(tag, requeue=True)

if __name__ == "__main__":
    main()
