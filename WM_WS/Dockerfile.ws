FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
# Hora de España (CET/CEST, cambio de hora incluido). Sin esto el contenedor va en UTC (1 h menos).
# Se escribe la regla completa para no depender del paquete tzdata, que la imagen slim puede no traer.
ENV TZ=CET-1CEST,M3.5.0,M10.5.0/3
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka cryptography
# Monitor: solo protocolos.py. Engine: protocolos.py (Monitor) y topics.py (Kafka)
COPY protocol.py topics.py ./
COPY WM_WS/ ./WM_WS/
ENV WS_STATE_DIR=/state
RUN mkdir -p /state
ENTRYPOINT ["python", "-u"]
 