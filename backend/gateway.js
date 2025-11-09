import { WebSocketServer } from 'ws';
import { Kafka } from 'kafkajs';

// Configuración Kafka
const kafka = new Kafka({
  clientId: 'gateway',
  brokers: ['localhost:9092'],
});

const consumidor = kafka.consumer({ groupId: 'grupo-gateway' });
await consumidor.connect();
await consumidor.subscribe({ topic: 'txn.events', fromBeginning: true });

// Servidor WebSocket
const wss = new WebSocketServer({ port: 3002 });
console.log(' Gateway WebSocket escuchando en el puerto 3002');

const clientes = new Map(); // idTransaccion → socket

// Manejar nuevas conexiones
wss.on('connection', (ws) => {
  console.log(' Nuevo cliente conectado al Gateway');

  ws.on('message', (msg) => {
    const { idTransaccion } = JSON.parse(msg);
    clientes.set(idTransaccion, ws);
    console.log(` Cliente suscrito a la transacción ${idTransaccion}`);
  });

  ws.on('close', () => {
    console.log(' Cliente desconectado');
  });
});

// Reenviar eventos de Kafka a los clientes
consumidor.run({
  eachMessage: async ({ message }) => {
    const evento = JSON.parse(message.value.toString());
    const id = message.key.toString();
    const ws = clientes.get(id);

    if (ws) {
      // Normalizar a { type, payload } para que el frontend lo entienda
      const mapped = { 
        type: evento.tipo ?? evento.type,
        payload: evento.datos ?? evento.payload ?? evento,
      };
      ws.send(JSON.stringify(mapped));
      console.log(` Evento reenviado a cliente (${mapped.type})`);
    }
  },
});
