import { Kafka } from 'kafkajs';

// Configuración del consumidor y productor Kafka
const kafka = new Kafka({
  clientId: 'orquestador',
  brokers: ['localhost:9092'],
});

const consumidor = kafka.consumer({ groupId: 'grupo-orquestador' });
const productor = kafka.producer();

await consumidor.connect();
await productor.connect();
await consumidor.subscribe({ topic: 'txn.commands', fromBeginning: true });

console.log(' Orquestador conectado a Kafka y escuchando comandos...');

// Función auxiliar para demorar pasos del flujo
const esperar = (ms) => new Promise((r) => setTimeout(r, ms));

consumidor.run({
  eachMessage: async ({ message }) => {
    const evento = JSON.parse(message.value.toString());
    const id = message.key.toString();
    const tipo = evento.tipo;

    console.log(` Procesando ${tipo} para transacción ${id}`);

    try {
      if (tipo === 'TransaccionIniciada') {
        // Reservar fondos
        console.log(' Reservando fondos...');
        await productor.send({
          topic: 'txn.events',
          messages: [
            {
              key: id,
              value: JSON.stringify({
                tipo: 'FondosReservados',
                datos: { ok: true, holdId: 'H123', monto: evento.datos.monto },
              }),
            },
          ],
        });

        await esperar(1000);

        //Verificación antifraude
        console.log(' Ejecutando control antifraude...');
        const riesgo = Math.random() < 0.8 ? 'BAJO' : 'ALTO';
        await productor.send({
          topic: 'txn.events',
          messages: [
            {
              key: id,
              value: JSON.stringify({
                tipo: 'FraudeVerificado',
                datos: { riesgo },
              }),
            },
          ],
        });

        await esperar(1000);

        if (riesgo === 'ALTO') {
          console.log(' Riesgo alto detectado → Reversando transacción...');
          await productor.send({
            topic: 'txn.events',
            messages: [
              {
                key: id,
                value: JSON.stringify({
                  tipo: 'TransaccionRevertida',
                  datos: { motivo: 'Fraude detectado' },
                }),
              },
            ],
          });
          return;
        }

        //  Confirmar transacción
        console.log('Confirmando transacción...');
        await productor.send({
          topic: 'txn.events',
          messages: [
            {
              key: id,
              value: JSON.stringify({
                tipo: 'TransaccionConfirmada',
                datos: { ledgerId: 'L456' },
              }),
            },
          ],
        });

        await esperar(1000);

        //  Notificar al usuario
        console.log(' Enviando notificación...');
        await productor.send({
          topic: 'txn.events',
          messages: [
            {
              key: id,
              value: JSON.stringify({
                tipo: 'NotificacionEnviada',
                datos: { canales: ['email'] },
              }),
            },
          ],
        });

        console.log(`Flujo completado para ${id}`);
      }
    } catch (error) {
      console.error(' Error procesando transacción:', error);
      await productor.send({
        topic: 'txn.dlq',
        messages: [{ key: id, value: message.value }],
      });
    }
  },
});
