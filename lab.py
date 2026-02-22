import faust
import json
from datetime import datetime

app = faust.App(
    'pos_stream_app',
    broker='kafka://localhost:9092',
    value_serializer='raw',
)

pos_landing_topic = app.topic('pos-landing')
pos_transform_topic = app.topic('pos-transform')

@app.agent(pos_landing_topic)
async def process_pos(transactions):
    async for transaction in transactions:
        try:
            data = json.loads(transaction.decode("utf-8"))
            
            data['processed_time'] = str(datetime.now())
            data['status'] = 'processed'   

            print("Processed ID:", data.get("transaction_id"))

            await pos_transform_topic.send(
                value=json.dumps(data).encode("utf-8")
            )

        except Exception as e:
            print("Error:", e)