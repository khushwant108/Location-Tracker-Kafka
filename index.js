import http from 'node:http'
import express from 'express'
import {Server} from 'socket.io'
import path from 'node:path'
import {kafkaClient} from './kafka-client.js'


async function main() {
    const PORT = process.env.PORT || 8000;
    const app = express();
    
    const server = http.createServer(app);
    const io = new Server(server);
    
    const kafkaProducer = kafkaClient.producer();
    await kafkaProducer.connect();

    const kafkaConsumer = kafkaClient.consumer({ groupId: `socket-server-${PORT}` });
    await kafkaConsumer.connect();
    await kafkaConsumer.subscribe({ topic: 'location-updates', fromBeginning: true });

    await kafkaConsumer.run({
        eachMessage: async ({ message, heartbeat }) => {
            const data = JSON.parse(message.value.toString());
            console.log(`KafkaConsumer data Recieved:`, data);

            io.emit('server:location:update', {id: data.id, latitude: data.latitude, longitude: data.longitude});
            await heartbeat();
        }
    });


    io.on('connection', async (socket) => {
        console.log(`[Socket: ${socket.id}] A user connected`);

        socket.on('client:location:update', async (locationData) => {
            const { latitude, longitude } = locationData;
            console.log(`[Socket: ${socket.id}]:clent:location:update, locationData:`, locationData);
            await kafkaProducer.send({
                topic: 'location-updates',
                messages: [
                    {
                        key: socket.id,
                        value: JSON.stringify({ id: socket.id, latitude, longitude })
                    }
                ]
            });
        });


        socket.on('disconnect', () => {
            console.log('A user disconnected');
        });
    });

    app.use(express.static(path.resolve('./public')));

    app.get('/health', (req, res) => {
        return res.json({healthy: true});
    });

    server.listen(PORT, () => {
        console.log(`Server is running on port http://localhost:${PORT}`);
    });
}




main();