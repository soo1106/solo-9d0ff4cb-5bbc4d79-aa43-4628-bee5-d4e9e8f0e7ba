FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .
COPY templates ./templates

ENV DISK_FILE=/data/disk.img \
    BLOCK_SIZE=512 \
    NUM_BLOCKS=64 \
    LOG_BLOCKS=4 \
    PORT=5000

EXPOSE 5000
VOLUME ["/data"]

CMD ["python", "app.py"]
