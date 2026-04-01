import pika
import sys

# 1. Cấu hình xác thực
credentials = pika.PlainCredentials('admin', '123456')

# 2. Kết nối tới HAProxy
parameters = pika.ConnectionParameters(
    host='localhost',
    port=5672,
    virtual_host='/',
    credentials=credentials
)

def callback(ch, method, properties, body):
    print(f" [x] Received: {body.decode()}")
    # 3. Ack (Xác nhận) đã xử lý xong tin nhắn - Rất quan trọng trong SRE để tránh mất data
    ch.basic_ack(delivery_tag=method.delivery_tag)

try:
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    channel.exchange_declare(exchange='sre_exchange', exchange_type='fanout', durable=True)
    # 4. Khai báo Quorum Queue (Nếu trong definitions.json đã có thì lệnh này chỉ để kiểm tra)
    channel.queue_declare(
        queue='sre_quorum_test', 
        durable=True, 
        arguments={
            'x-queue-type': 'quorum',
            'x-quorum-initial-group-size': 3  # Thêm dòng này vào
        }
    )
    channel.queue_bind(exchange='sre_exchange', queue='sre_quorum_test')
    # 5. Giới hạn mỗi lần chỉ nhận 1 tin (Fair Dispatch)
    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(queue='sre_quorum_test', on_message_callback=callback)

    print(' [*] Waiting for messages. To exit press CTRL+C')
    channel.start_consuming()

except pika.exceptions.AMQPConnectionError:
    print(" [!] Error: Kết nối thất bại. Kiểm tra HAProxy và Cluster Nodes.")
except KeyboardInterrupt:
    print("\n [!] Consumer stopped.")
    connection.close()