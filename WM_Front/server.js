// WM_Front: sirve la web y reenvia (proxy) las lecturas GET a API_Central.
// El navegador solo habla con el Front -> sin problemas de CORS y la API puede ir por la red interna de Railway.
const express = require('express');
const path = require('path');

const app = express();
const PUERTO = process.env.PORT || 3000;
const API_CENTRAL = process.env.API_CENTRAL_URL || 'http://localhost:8080';

app.use(express.static(path.join(__dirname, 'public')));

// Solo GET: la web publica NO puede revocar claves ni enviar alertas
app.get('/api/*', async (req, res) => {
  try {
    const respuesta = await fetch(API_CENTRAL + req.originalUrl, { signal: AbortSignal.timeout(3000) });
    res.status(respuesta.status).type('application/json').send(await respuesta.text());
  } catch (error) {
    res.status(502).json({ error: 'Imposible conectar con API_Central' });
  }
});

app.listen(PUERTO, () => console.log(`WM_Front en http://0.0.0.0:${PUERTO} -> ${API_CENTRAL}`));
