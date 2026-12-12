FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
ENV TZ=CET-1CEST,M3.5.0,M10.5.0/3
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka cryptography
# Monitor: protocol.py + cifrado.py (+ ca.crt para verificar al Registry). Engine: + topics.py
COPY protocol.py topics.py cifrado.py ./
COPY certs/ca.crt ./certs/
COPY WM_WS/ ./WM_WS/
ENV WS_STATE_DIR=/state
RUN mkdir -p /state
ENTRYPOINT ["python", "-u"]
