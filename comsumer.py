from kafka import KafkaConsumer
import json
from datetime import datetime

consumer = KafkaConsumer(
    'zoomi-transform-topic',          # เปลี่ยนชื่อ topic
    group_id='zoomi-group',           # เปลี่ยน group id
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest'
)

print("Zoomi Final Consumer Started...")

with open('zoomi_output.json', 'w', encoding='utf-8') as f:
    for message in consumer:
        decoded_string = message.value.decode("utf-8")
        data = json.loads(decoded_string)

        print("Received:", data)

        # เพิ่ม field ตอนเขียนไฟล์
        data["consumed_at"] = str(datetime.now())

        f.write(json.dumps(data) + "\n")
        f.flush()