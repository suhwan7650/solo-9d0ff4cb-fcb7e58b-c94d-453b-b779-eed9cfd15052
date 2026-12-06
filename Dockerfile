FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    WEB_HOST=0.0.0.0 \
    WEB_PORT=8080 \
    RECV_HOST=0.0.0.0 \
    RECV_PORT=15000 \
    FORWARD_HOST=127.0.0.1 \
    FORWARD_PORT=15001 \
    SOURCE_A_HOST=127.0.0.1 \
    SOURCE_A_PORT=16101 \
    SOURCE_B_HOST=127.0.0.1 \
    SOURCE_B_PORT=16102

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py forwarder.py udp_demo.py ./
COPY templates ./templates

# 默认镜像即演练模式；容器内下游监听为 127.0.0.1:15001，页面可查实收。

# 非 root 运行
RUN useradd --create-home --uid 10001 appuser
USER appuser

EXPOSE 8080 15000
# UDP 接收 15000（两路共用）；下游监听 15001 只在容器内可见。
CMD ["python", "app.py"]
