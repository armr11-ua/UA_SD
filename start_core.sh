#!/bin/sh
# Railway / compose: Registry (segundo plano) + Central (primer plano) en el MISMO contenedor,
# porque comparten la BD SQLite del volumen /data (en Railway un volumen no se comparte entre servicios).

# La clave privada del Registry NO va en la imagen: llega como variable (Railway) o como fichero montado (compose)
if [ -n "$REGISTRY_KEY_PEM" ]; then
  printf '%s\n' "$REGISTRY_KEY_PEM" > /tmp/registry.key
  chmod 600 /tmp/registry.key
fi

# Si el Registry se cae, se relanza solo sin tocar la Central (resiliencia: se reinicia el minimo)
(
  while true; do
    python -u WM_Registry/WM_Registry.py "${REGISTRY_PORT:-8443}" "$DB_PATH" \
           certs/registry.crt "${REGISTRY_KEY_FILE:-/tmp/registry.key}"
    echo "[REGISTRY] WM_Registry caido. Reiniciandolo en 3 s..."
    sleep 3
  done
) &

exec python -u WM_Central/WM_Central.py "$CENTRAL_PORT" "${KAFKA_BROKER:?define KAFKA_BROKER}" "$DB_PATH"
