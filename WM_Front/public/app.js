async function pedir(ruta) {
  const respuesta = await fetch(ruta);
  if (!respuesta.ok) throw new Error((await respuesta.json()).error || respuesta.status);
  return respuesta.json();
}
const escapar = t => String(t ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));

function textoClima(ws) {
  const c = ws.clima || {};
  let texto = c.ciudad ? `${escapar(c.ciudad)} ${escapar(c.temperatura)}°C ${ws.alerta_clima ? '<b style="color:#b00020">ALERTA</b>' : ''}` : '—';
  if (c.error) texto += `<br><span style="color:#b00020">${escapar(c.error)}</span>`;
  return texto;
}

function pintarWS(lista) {
  document.getElementById('tabla-ws').innerHTML = lista.map(ws => `
    <tr class="${escapar(ws.estado)}">
      <td>${escapar(ws.id)}</td><td>${escapar(ws.ubicacion)}</td><td>${escapar(ws.pais)}</td>
      <td><b>${escapar(ws.estado).replaceAll('_', ' ')}</b></td>
      <td>${ws.registrada ? 'Registrada' : 'No registrada'}</td>
      <td>${escapar(ws.token)}</td><td>${escapar(ws.ip) || '—'}</td>
      <td>${ws.estado === 'REGANDO' ? ws.caudal : '—'}</td>
      <td>${ws.estado === 'REGANDO' ? ws.volumen : '—'}</td>
      <td>${escapar(ws.operario) || '—'}</td>
      <td>${textoClima(ws)}</td>
    </tr>`).join('');
}

function pintarOperarios(lista) {
  document.getElementById('operarios').innerHTML = lista.length ? lista.map(op => `
    <tr>
      <td>${escapar(op.id)}</td>
      <td>${op.regando_en ? `Regando en WS ${escapar(op.regando_en)}` : 'Sin riego en curso'}</td>
    </tr>`).join('') : '<tr><td colspan="2">Sin operarios</td></tr>';
}

function pintarAlertas(lista) {
  const conAlerta = lista.filter(c => c.alerta);
  document.getElementById('alertas').innerHTML = conAlerta.length
    ? conAlerta.map(c => `
      <tr>
        <td>${escapar(c.idWS)}</td><td>${escapar(c.ciudad)}</td>
        <td>${escapar(c.temperatura)}°C</td><td>${escapar(c.motivo || c.descripcion)}</td>
      </tr>`).join('')
    : '<tr><td colspan="4">Sin alertas climáticas</td></tr>';
}

function pintarAuditoria(lista) {
  document.getElementById('auditoria').innerHTML = lista.map(e => `
    <tr>
      <td>${escapar(e.fecha)}</td><td>${escapar(e.modulo)}</td><td><b>${escapar(e.accion)}</b></td>
      <td>${escapar(e.quien)}</td><td>${escapar(e.ip)}</td><td>${escapar(e.descripcion)}</td>
    </tr>`).join('');
}

function pintarLogs(lista) {
  document.getElementById('logs').innerHTML = lista.map(linea => `<li>${escapar(linea)}</li>`).join('');
}

async function actualizar() {
  try {
    const [ws, operarios, clima, auditoria, logs] = await Promise.all(
      ['/api/ws', '/api/operarios', '/api/clima', '/api/auditoria', '/api/logs'].map(pedir));
    pintarWS(ws); pintarOperarios(operarios); pintarAlertas(clima);
    pintarAuditoria(auditoria); pintarLogs(logs);
    document.getElementById('aviso').textContent = '';
  } catch (error) {
    document.getElementById('aviso').textContent = `AVISO: ${error.message}: los datos NO están actualizados`;
  }
}
setInterval(actualizar, 2000);
actualizar();
