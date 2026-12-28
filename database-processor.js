import {kafkaClient} from './kafka-client.js'

async function init() {
    const kafkaConsumer = kafkaClient.consumer({ groupId: `database-processor` });
    await kafkaConsumer.connect();
    await kafkaConsumer.subscribe({ topic: 'location-updates', fromBeginning: true });

    await kafkaConsumer.run({
        eachMessage: async ({ message, heartbeat }) => {
            const data = JSON.parse(message.value.toString());
            console.log(`INSERT into DB table`, data);

            await heartbeat();
        } 
    })
};
  
init();