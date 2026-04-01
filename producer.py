import pika
import time
import sys

# 1. Cấu hình xác thực (Credentials)
credentials = pika.PlainCredentials('admin', '123456')

# 2. Kết nối tới HAProxy (Chạy tại localhost port 5672)
parameters = pika.ConnectionParameters(
    host='localhost',
    port=5672,
    virtual_host='/',
    credentials=credentials
)

try:
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    # 3. Khai báo Exchange (Fanout để đẩy tới mọi Queue bind với nó)
    channel.exchange_declare(exchange='sre_exchange', exchange_type='fanout', durable=True)

    print(" [*] Producer started. Press Ctrl+C to exit.")

    message_id = 1
    while True:
        message = f"SRE Lab Message ID: {message_id} - Timestamp: {time.ctime()}"
        
        # 4. Publish message với chế độ Delivery Mode = 2 (Persistent) để không mất tin khi node sập
        channel.basic_publish(
            exchange='sre_exchange',
            routing_key='',
            body=message,
            properties=pika.BasicProperties(
                delivery_mode=2,  # Làm cho tin nhắn bền vững
            )
        )
        
        print(f" [x] Sent: {message}")
        message_id += 1
        time.sleep(2) # Gửi chậm để dễ quan sát Load Balance trên HAProxy

except pika.exceptions.AMQPConnectionError:
    print(" [!] Error: Không thể kết nối tới HAProxy. Hãy kiểm tra container haproxy_lb.")
except KeyboardInterrupt:
    print("\n [!] Producer stopped.")
    connection.close()