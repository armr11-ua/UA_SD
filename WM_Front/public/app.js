async function pedir(ruta) {
  const respuesta = await fetch(ruta);
  if (!respuesta.ok) throw new Error((await respuesta.json().catch(() => ({}))).error || `HTTP ${respuesta.status}`);
  return respuesta.json();
}
const escapar = t => String(t ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const $ = id => document.getElementById(id);

const ESTADOS = {
  REGANDO: 'Regando',
  DISPONIBLE: 'Disponible',
  FUGA: 'Fuga',
  FUERA_DE_SERVICIO: 'Fuera de servicio',
  DESCONECTADA: 'Desconectada',
};
const nombreEstado = e => ESTADOS[e] || String(e ?? '').replaceAll('_', ' ');

// ---------- Estaciones (parcelas) ----------
// Cada parcela se crea una vez y se reutiliza: si rehiciéramos el innerHTML entero
// cada 2 s, la animación del agua se reiniciaría en cada refresco.
const parcelas = new Map();

function ordenarEstaciones(lista) {
  return [...lista].sort((a, b) => String(a.id).localeCompare(String(b.id), 'es', { numeric: true }));
}

function textoClima(ws) {
  const c = ws.clima || {};
  if (c.error) return `<span class="alerta-clima" title="${escapar(c.error)}">Sin datos: ${escapar(c.error)}</span>`;
  if (!c.ciudad) return '—';
  const base = `${escapar(c.ciudad)}, ${escapar(c.temperatura)} °C`;
  return ws.alerta_clima ? `${base} <span class="alerta-clima">Alerta climática</span>` : base;
}

function contenidoParcela(ws) {
  const lectura = ws.estado === 'REGANDO'
    ? `<div class="lectura">
         <div><span>Caudal</span><strong>${escapar(ws.caudal)} L/min</strong></div>
         <div><span>Volumen</span><strong>${escapar(ws.volumen)} L</strong></div>
       </div>`
    : `<p class="reposo">${ws.estado === 'DISPONIBLE' ? 'Lista para regar' :
                         ws.estado === 'FUGA' ? 'Riego detenido por fuga' :
                         ws.estado === 'FUERA_DE_SERVICIO' ? 'Parada por la central' :
                         ws.estado === 'DESCONECTADA' ? 'Sin señal del monitor' : ''}</p>`;
  return `
    <div class="parcela-cabeza">
      <h3 class="ws-id">WS ${escapar(ws.id)}</h3>
      <span class="estado">${escapar(nombreEstado(ws.estado))}</span>
    </div>
    <p class="lugar">${escapar(ws.ubicacion) || 'Sin ubicación'}${ws.pais && ws.pais !== '-' ? `, ${escapar(ws.pais)}` : ''}</p>
    ${lectura}
    <dl class="detalles">
      <dt>Operario</dt><dd>${escapar(ws.operario) || '—'}</dd>
      <dt>Clima</dt><dd>${textoClima(ws)}</dd>
      <dt>Registro</dt><dd>${ws.registrada ? 'Registrada' : 'No registrada'}</dd>
      <dt>Token</dt><dd title="${escapar(ws.token)}">${escapar(ws.token) || '—'}</dd>
      <dt>IP</dt><dd>${escapar(ws.ip) || '—'}</dd>
    </dl>`;
}

function pintarWS(lista) {
  const campo = $('campo');
  if (!lista.length) {
    parcelas.clear();
    campo.innerHTML = '<p class="campo-vacio">Aún no hay estaciones. Aparecerán aquí en cuanto un monitor se conecte a la central.</p>';
    return;
  }
  campo.querySelector('.campo-vacio')?.remove();

  const vistas = new Set();
  ordenarEstaciones(lista).forEach((ws, i) => {
    let parcela = parcelas.get(ws.id);
    if (!parcela) {
      parcela = document.createElement('article');
      parcela.innerHTML = '<div class="agua" aria-hidden="true"></div><div class="contenido"></div>';
      parcelas.set(ws.id, parcela);
    }
    parcela.className = `parcela ${ws.estado}`;
    parcela.setAttribute('aria-label', `Estación ${ws.id}, ${nombreEstado(ws.estado)}`);
    const html = contenidoParcela(ws);
    const contenido = parcela.querySelector('.contenido');
    if (contenido.dataset.html !== html) { contenido.innerHTML = html; contenido.dataset.html = html; }
    if (campo.children[i] !== parcela) campo.insertBefore(parcela, campo.children[i] || null);
    vistas.add(ws.id);
  });
  for (const [id, parcela] of parcelas) {
    if (!vistas.has(id)) { parcela.remove(); parcelas.delete(id); }
  }
}

function pintarLeyenda(lista) {
  const cuenta = {};
  lista.forEach(ws => { cuenta[ws.estado] = (cuenta[ws.estado] || 0) + 1; });
  $('leyenda').innerHTML = Object.keys(ESTADOS).map(e => `
    <li><span class="muestra ${e}" aria-hidden="true"></span>${ESTADOS[e]} <b>${cuenta[e] || 0}</b></li>`).join('');
}

// ---------- Paneles secundarios ----------
function pintarOperarios(lista) {
  $('operarios').innerHTML = lista.length ? lista.map(op => `
    <li><span class="quien">${escapar(op.id)}</span>
        ${op.regando_en ? `<span class="que activo">Regando en WS ${escapar(op.regando_en)}</span>`
                        : '<span class="que">Sin riego en curso</span>'}</li>`).join('')
    : '<li class="vacio">No hay operarios conectados.</li>';
}

function pintarAlertas(lista) {
  const conAlerta = lista.filter(c => c.alerta);
  $('alertas').innerHTML = conAlerta.length ? conAlerta.map(c => `
    <li><span class="quien">WS ${escapar(c.idWS)}</span>
        <span class="que grave">${escapar(c.ciudad)}, ${escapar(c.temperatura)} °C: ${escapar(c.motivo || c.descripcion)}</span></li>`).join('')
    : '<li class="vacio">Sin alertas. Todas las estaciones pueden regar.</li>';
}

function pintarAuditoria(lista) {
  $('auditoria').innerHTML = lista.length ? lista.map(e => `
    <tr>
      <td class="fecha">${escapar(e.fecha)}</td><td>${escapar(e.modulo)}</td><td class="accion">${escapar(e.accion)}</td>
      <td>${escapar(e.quien)}</td><td>${escapar(e.ip)}</td><td>${escapar(e.descripcion)}</td>
    </tr>`).join('')
    : '<tr><td colspan="6">Todavía no hay eventos registrados.</td></tr>';
}

function pintarLogs(lista) {
  const caja = $('logs');
  const alFinal = caja.scrollHeight - caja.scrollTop - caja.clientHeight < 20;
  caja.innerHTML = lista.map(linea => `<li>${escapar(linea)}</li>`).join('');
  if (alFinal) caja.scrollTop = caja.scrollHeight;
}

// ---------- Ciclo de refresco ----------
const hora = () => new Date().toLocaleTimeString('es-ES');
let ultimaHora = null;

async function actualizar() {
  try {
    const [ws, operarios, clima, auditoria, logs] = await Promise.all(
      ['/api/ws', '/api/operarios', '/api/clima', '/api/auditoria', '/api/logs'].map(pedir));
    pintarWS(ws); pintarLeyenda(ws);
    pintarOperarios(operarios); pintarAlertas(clima);
    pintarAuditoria(auditoria); pintarLogs(logs);
    ultimaHora = hora();
    $('raiz').classList.remove('sin-conexion');
    $('estado-conexion').textContent = 'Actualizado';
    $('hora').textContent = ultimaHora;
  } catch (error) {
    $('raiz').classList.add('sin-conexion');
    $('estado-conexion').textContent = 'Sin conexión';
    $('aviso').textContent = ultimaHora
      ? `No se puede leer la central (${error.message}). Los datos son de las ${ultimaHora}; se reintenta cada 2 segundos.`
      : `No se puede leer la central (${error.message}). Se reintenta cada 2 segundos.`;
  }
}
setInterval(actualizar, 2000);
actualizar();
