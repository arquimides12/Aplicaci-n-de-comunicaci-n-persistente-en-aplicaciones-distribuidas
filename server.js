// ============================================================
//  AIDA_Conexion — Servidor WebSocket
//  Tecnología: Node.js + ws
// ============================================================
 
const http = require("http");
const WebSocket = require("ws");
const fs = require("fs");
const path = require("path");
 
// ── 1. Servidor HTTP (sirve el index.html al navegador) ──────
const server = http.createServer((req, res) => {
  const filePath = path.join(__dirname, "index.html");
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); res.end("No encontrado"); return; }
    res.writeHead(200, { "Content-Type": "text/html" });
    res.end(data);
  });
});
 
// ── 2. Servidor WebSocket sobre el mismo puerto ──────────────
//  REQUISITO: Conexión WebSocket cliente-servidor 
const wss = new WebSocket.Server({ server });
 
// ── 3. Memoria temporal (sin base de datos) ──────────────────
//  RETO: Historial temporal  |  Usuarios conectados 
let historial = [];          // guarda los últimos 50 mensajes
let usuarios  = {};          // { ws: { nombre, sala, color } }
let salas     = {            // RETO: Salas o canales 
  "General"    : [],
  "Aleatorio"  : [],
  "Tecnología" : [],
  "WebSocket"  : [],
  "Soporte"    : []
};
 
// ── 4. Helpers ────────────────────────────────────────────────
// Devuelve cuántos usuarios hay en cada sala
function contarPorSala() {
  const conteo = {};
  Object.keys(salas).forEach(s => conteo[s] = 0);
  Object.values(usuarios).forEach(u => {
    if (conteo[u.sala] !== undefined) conteo[u.sala]++;
  });
  return conteo;
}
 
// Envía un objeto JSON a UN cliente
function enviarA(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}
 
// Envía a TODOS los clientes de una sala (o a todos si sala=null)
function broadcast(obj, sala = null, excluir = null) {
  wss.clients.forEach(cliente => {
    if (cliente === excluir) return;
    if (sala && usuarios[cliente]?.sala !== sala) return;
    enviarA(cliente, obj);
  });
}
 
// Broadcast global con lista de usuarios y conteo de salas
function actualizarPresencia() {
  const lista = Object.values(usuarios).map(u => ({
    nombre: u.nombre,
    sala  : u.sala,
    color : u.color
  }));
  broadcast({ tipo: "presencia", usuarios: lista, conteoSalas: contarPorSala() });
}
 
// ── 5. Evento: cliente se conecta ────────────────────────────
//  REQUISITO: Comunicación persistente 
//  RETO: Notificación de conexión 
wss.on("connection", (ws) => {
  console.log("🟢 Nuevo cliente conectado");
 
  // ── 6. Evento: llega un mensaje del cliente ────────────────
  ws.on("message", (raw) => {
    let datos;
    try { datos = JSON.parse(raw); }
    catch { return; }                 // ignorar mensajes malformados
 
    const tipo = datos.tipo;
 
    // ── REGISTRO: el cliente envía su nombre y sala elegida ──
    if (tipo === "registro") {
      usuarios[ws] = {
        nombre: datos.nombre,
        sala  : datos.sala || "General",
        color : datos.color || "#00d4c8"
      };
 
      // Enviar historial de la sala al recién llegado 
      const histSala = salas[usuarios[ws].sala] || [];
      enviarA(ws, { tipo: "historial", mensajes: histSala });
 
      // Notificar a la sala que llegó alguien 
      broadcast(
        { tipo: "sistema", texto: `${datos.nombre} se ha unido a la sala.`, hora: new Date().toLocaleTimeString() },
        usuarios[ws].sala
      );
 
      actualizarPresencia();
      console.log(`👤 ${datos.nombre} → sala: ${usuarios[ws].sala}`);
    }
 
    // ── MENSAJE DE TEXTO ─────────────────────────────────────
    //  REQUISITO: Envío y recepción de mensajes 
    else if (tipo === "mensaje") {
      const sala = usuarios[ws]?.sala || "General";
      const msg  = {
        tipo   : "mensaje",
        nombre : usuarios[ws]?.nombre || "Anónimo",
        color  : usuarios[ws]?.color  || "#fff",
        texto  : datos.texto,
        hora   : new Date().toLocaleTimeString()
      };
 
      // Guardar en historial temporal (máx 50 por sala)
      if (!salas[sala]) salas[sala] = [];
      salas[sala].push(msg);
      if (salas[sala].length > 50) salas[sala].shift();
 
      broadcast(msg, sala);          // enviar a todos en la sala
    }
 
    // ── CAMBIO DE SALA ───────────────────────────────────────
    //  RETO: Salas o canales 
    else if (tipo === "cambiarSala") {
      const salaAnterior = usuarios[ws]?.sala;
      const salaNueva    = datos.sala;
 
      if (salaAnterior) {
        broadcast(
          { tipo: "sistema", texto: `${usuarios[ws].nombre} salió de la sala.`, hora: new Date().toLocaleTimeString() },
          salaAnterior
        );
      }
 
      usuarios[ws].sala = salaNueva;
 
      const histSala = salas[salaNueva] || [];
      enviarA(ws, { tipo: "historial", mensajes: histSala });
 
      broadcast(
        { tipo: "sistema", texto: `${usuarios[ws].nombre} se ha unido a la sala.`, hora: new Date().toLocaleTimeString() },
        salaNueva
      );
 
      actualizarPresencia();
    }
 
    // ── INDICADOR DE ESCRITURA ───────────────────────────────
    //  RETO: Indicador de escritura 
    else if (tipo === "escribiendo") {
      const sala = usuarios[ws]?.sala;
      broadcast(
        { tipo: "escribiendo", nombre: usuarios[ws]?.nombre, estado: datos.estado },
        sala,
        ws                           // no enviarlo al mismo que escribe
      );
    }
 
    // ── IMAGEN o ARCHIVO ─────────────────────────────────────
    //  RETO: Envío de imágenes  | Envío de archivos 
    else if (tipo === "imagen" || tipo === "archivo") {
      const sala = usuarios[ws]?.sala || "General";
      const msg  = {
        tipo      : datos.tipo,
        nombre    : usuarios[ws]?.nombre || "Anónimo",
        color     : usuarios[ws]?.color  || "#fff",
        nombreArchivo: datos.nombreArchivo,
        datos     : datos.datos,          // base64
        hora      : new Date().toLocaleTimeString()
      };
      broadcast(msg, sala);
      console.log(`📎 ${datos.tipo} enviado por ${msg.nombre} en ${sala}`);
    }
 
    // ── PIZARRA COLABORATIVA ─────────────────────────────────
    //  RETO: Pizarra online colaborativa 
    else if (tipo === "pizarra") {
      const sala = usuarios[ws]?.sala || "General";
      broadcast({ tipo: "pizarra", trazos: datos.trazos }, sala, ws);
    }
 
    // ── PEDIR HISTORIAL MANUALMENTE ──────────────────────────
    //  RETO: Historial temporal  (botón manual)
    else if (tipo === "pedirHistorial") {
      const sala     = usuarios[ws]?.sala || "General";
      const histSala = salas[sala] || [];
      enviarA(ws, { tipo: "historial", mensajes: histSala });
    }
  });
 
  // ── 7. Evento: cliente se desconecta ─────────────────────
  //  RETO: Notificación de desconexión 
  ws.on("close", () => {
    const usuario = usuarios[ws];
    if (usuario) {
      broadcast(
        { tipo: "sistema", texto: `${usuario.nombre} salió del chat.`, hora: new Date().toLocaleTimeString() },
        usuario.sala
      );
      delete usuarios[ws];
      actualizarPresencia();
      console.log(`🔴 ${usuario.nombre} desconectado`);
    }
  });
});
 
// ── 8. Arrancar el servidor ───────────────────────────────────
const PUERTO = 3000;
server.listen(PUERTO, () => {
  console.log(`AIDA_Conexion corriendo en http://localhost:${PUERTO}`);
});