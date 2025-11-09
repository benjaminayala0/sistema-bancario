import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";

const app = express();
app.use(cors());
app.use(express.json());

// Conexión con Kafka
const kafka = new Kafka({ clientId: "servicio-api", brokers: ["localhost:9092"] });
const producer = kafka.producer();

const conectarKafka = async () => {
  try {
    await producer.connect();
    console.log(" API conectada a Kafka");
  } catch (err) {
    console.error(" Error conectando a Kafka:", err.message);
    process.exit(1);
  }
};
conectarKafka();

//  Endpoint principal POST /transacciones
app.post("/transacciones", async (req, res) => {
  const { usuario, cuentaOrigen, cuentaDestino, monto, moneda } = req.body;

  //  Validación básica
  if (!usuario || !cuentaOrigen || !cuentaDestino || !monto) {
    return res.status(400).json({ error: " ⚠️ Faltan campos obligatorios." });
  }

  if (isNaN(Number(monto)) || Number(monto) <= 0) {
    return res.status(400).json({ error: "Monto inválido." });
  }

  const transaccion = {
    usuario,
    cuentaOrigen,
    cuentaDestino,
    monto,
    moneda: moneda || "USD",
    idTransaccion: Date.now().toString(),
  };

  console.log(`📤 Nueva transacción recibida: ${transaccion.idTransaccion}`);

  try {
    await producer.send({
      topic: "txn.commands",
      messages: [
        {
          key: transaccion.idTransaccion,
          value: JSON.stringify({
            tipo: "TransaccionIniciada",
            datos: transaccion,
          }),
        },
      ],
    });

    res.json({ estado: "OK", idTransaccion: transaccion.idTransaccion });
  } catch (err) {
    console.error(" Error publicando en Kafka:", err.message);
    res.status(500).json({ error: "No se pudo publicar el mensaje en Kafka." });
  }
});

app.listen(3001, () => {
  console.log(" Servidor API escuchando en http://localhost:3001");
});
