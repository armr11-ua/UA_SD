#!/bin/sh
# Genera la CA propia (solo la primera vez) y el certificado del Registry firmado por ella.
# Uso (desde Git Bash, en la raiz del proyecto):
#     sh certs/generar_certs.sh                          -> solo nombres locales
#     sh certs/generar_certs.sh xxxx.proxy.rlwy.net      -> + host publico del TCP Proxy de Railway
set -e
export MSYS_NO_PATHCONV=1          # Git Bash: que "/CN=..." no se convierta en una ruta de Windows
cd "$(dirname "$0")"

HOST_PUBLICO="$1"
DIAS_CA=3650
DIAS_CERT=365

# Configuracion minima propia (asi no dependemos del openssl.cnf de Git Bash)
cat > openssl_wm.cnf <<'EOF'
[req]
distinguished_name = dn
prompt = no
[dn]
CN = WM-CA
[v3_ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
EOF

# ---------- 1. CA propia (autofirmada). Solo si no existe ----------
if [ ! -f ca.key ]; then
  echo ">> Creando la CA (ca.key + ca.crt)"
  openssl req -x509 -new -newkey rsa:2048 -nodes -sha256 -days $DIAS_CA \
          -keyout ca.key -out ca.crt -config openssl_wm.cnf -extensions v3_ca
else
  echo ">> La CA ya existe: se reutiliza (las WS no necesitan un ca.crt nuevo)"
fi

# ---------- 2. Clave + peticion de firma (CSR) del Registry ----------
echo ">> Creando la clave y la CSR del Registry"
openssl req -new -newkey rsa:2048 -nodes -sha256 \
        -keyout registry.key -out registry.csr -subj "/CN=wm-registry" -config openssl_wm.cnf

# ---------- 3. La CA firma el certificado del Registry con sus nombres (SAN) ----------
SAN="DNS:localhost,DNS:central,DNS:registry,IP:127.0.0.1"
if [ -n "$HOST_PUBLICO" ]; then
  SAN="$SAN,DNS:$HOST_PUBLICO"
fi

cat > registry.ext <<EOF
basicConstraints = CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = $SAN
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid, issuer
EOF

echo ">> Firmando registry.crt (SAN: $SAN)"
openssl x509 -req -in registry.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
        -sha256 -days $DIAS_CERT -out registry.crt -extfile registry.ext

rm -f registry.csr registry.ext

# ---------- 4. Comprobacion ----------
openssl verify -CAfile ca.crt registry.crt
echo ">> Listo. Publicos: ca.crt, registry.crt   |   SECRETOS (no subir): ca.key, registry.key"
