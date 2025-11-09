"use client";
import { useState, useEffect } from "react";

export default function Page() {
  const [idTransaccion, setIdTransaccion] = useState(null);
  const [eventos, setEventos] = useState([]);
  const [form, setForm] = useState({
    usuario: "",
    cuentaOrigen: "",
    cuentaDestino: "",
    monto: "",
    moneda: "USD",
  });

  //  Iniciar transacción (con validaciones)
  async function iniciarTransaccion() {
    if (!form.usuario || !form.cuentaOrigen || !form.cuentaDestino || !form.monto) {
      alert("⚠️ Todos los campos son obligatorios.");
      return;
    }

    if (isNaN(Number(form.monto)) || Number(form.monto) <= 0) {
      alert("⚠️ El monto debe ser un número mayor a 0.");
      return;
    }

    try {
      const res = await fetch("http://localhost:3001/transacciones", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(form),
      });

      if (!res.ok) {
        const err = await res.json();
        alert(` Error del servidor: ${err.error || "Error desconocido"}`);
        return;
      }

      const data = await res.json();
      setIdTransaccion(data.idTransaccion);
      setEventos([]);
    } catch (err) {
      alert(" No se pudo conectar al servidor. Verificá que esté en ejecución.");
      console.error(err);
    }
  }

  //  Conexión WebSocket para recibir eventos
  useEffect(() => {
    if (!idTransaccion) return;

    const ws = new WebSocket("ws://localhost:3002");

    ws.onopen = () => {
      console.log("✅ Conectado al Gateway WebSocket");
      ws.send(JSON.stringify({ idTransaccion }));
    };

    ws.onmessage = (msg) => {
      try {
        const data = JSON.parse(msg.data);
        const evento = {
          tipo: data.tipo || data.type || "EventoDesconocido",
          datos: data.datos || data.payload || {},
        };
        console.log("📩 Evento recibido:", evento);
        setEventos((prev) => [...prev, evento]);
      } catch (error) {
        console.error(" Error procesando mensaje:", error);
      }
    };

    ws.onerror = (err) => console.error("⚠️ Error en WebSocket:", err);
    ws.onclose = () => console.log(" Conexión WebSocket cerrada");

    return () => ws.close();
  }, [idTransaccion]);

  //  Renderizado
  return (
    <main style={{ backgroundColor: "black", color: "white", minHeight: "100vh", padding: 20 }}>
      <h1 style={{ marginBottom: 20 }}>Sistema de Eventos Bancarios</h1>

      <div style={{ display: "flex", flexDirection: "column", gap: 8, width: "300px" }}>
        <input
          placeholder="Usuario"
          value={form.usuario}
          onChange={(e) => setForm({ ...form, usuario: e.target.value })}
        />
        <input
          placeholder="Cuenta origen"
          value={form.cuentaOrigen}
          onChange={(e) => setForm({ ...form, cuentaOrigen: e.target.value })}
        />
        <input
          placeholder="Cuenta destino"
          value={form.cuentaDestino}
          onChange={(e) => setForm({ ...form, cuentaDestino: e.target.value })}
        />
        <input
          placeholder="Monto"
          type="number"
          value={form.monto}
          onChange={(e) => setForm({ ...form, monto: e.target.value })}
        />
        <button onClick={iniciarTransaccion}>Iniciar transacción</button>
      </div>

      <hr style={{ margin: "20px 0" }} />

      <h2>Eventos</h2>
      <ul>
        {eventos.map((e, i) => (
          <li key={i}>
            <b>{e.tipo}</b> → {JSON.stringify(e.datos)}
          </li>
        ))}
      </ul>
    </main>
  );
}
