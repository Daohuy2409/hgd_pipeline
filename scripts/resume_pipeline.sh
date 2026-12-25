#!/bin/bash
# =============================================================================
# streaming_pipeline/scripts/resume_pipeline.sh
# SCRIPT TỰ ĐỘNG KHỞI ĐỘNG LẠI TOÀN BỘ PIPELINE SAU KHI BẬT MÁY (RESUME)
# =============================================================================

ENV_FILE="/home/azureuser/streaming_pipeline/.env.c360"
if [[ ! -r "$ENV_FILE" ]]; then
    echo "[ERROR] Không đọc được runtime env: $ENV_FILE" >&2
    exit 1
fi
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

echo "======================================================================"
echo "[*] Đang khởi động lại cụm Docker containers..."
echo "======================================================================"
sudo docker start postgres kafka debezium kafka-ui spark-job

echo "[*] Đang đợi Kafka Connect (cổng 8083) sẵn sàng..."
while ! curl -s http://localhost:8083/connectors > /dev/null; do
    sleep 3
done
echo "[+] Kafka Connect đã sẵn sàng!"

# 1. Khởi động lại Delta Generator (sinh 200 biến động / 20 giây)
if pgrep -f "02_delta_generator.py" > /dev/null; then
    echo "[!] Delta Generator đang chạy."
else
    nohup python3 /home/azureuser/streaming_pipeline/scripts/02_delta_generator.py --continuous --interval 20 --batch-size 200 > /home/azureuser/streaming_pipeline/scripts/delta_gen.log 2>&1 &
    echo "[+] Đã khởi động lại Delta Generator (PID $!)."
fi

# 2. Khởi động lại C360 Queue Consumer (tiêu thụ hàng đợi C360 mỗi 30 giây)
if pgrep -f "07_c360_queue_consumer.py" > /dev/null; then
    echo "[!] C360 Queue Consumer đang chạy."
else
    nohup python3 -u /home/azureuser/streaming_pipeline/scripts/07_c360_queue_consumer.py --interval 30 > /home/azureuser/streaming_pipeline/scripts/consumer.log 2>&1 &
    echo "[+] Đã khởi động lại C360 Queue Consumer (PID $!)."
fi

# 3. Khởi động C360 REST API bằng runtime env quyền hạn chế.
if pgrep -f "streaming_pipeline.api.run_server" > /dev/null; then
    echo "[!] C360 REST API đang chạy."
else
    nohup /home/azureuser/streaming_pipeline/scripts/run_c360_api.sh \
        > /home/azureuser/streaming_pipeline/api/api.log 2>&1 &
    echo "[+] Đã khởi động C360 REST API (PID $!)."
fi

echo "======================================================================"
echo "[+] TOÀN BỘ PIPELINE ĐÃ HOẠT ĐỘNG BÌNH THƯỜNG TRỞ LẠI!"
echo "======================================================================"

