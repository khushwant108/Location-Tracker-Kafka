import {kafkaClient} from './kafka-client.js'


async function setup() {
    const admin = kafkaClient.admin();
    console.log('Connecting to Kafka...');

    await admin.connect();
    console.log('Connecting to Kafka Success...');


    await admin.createTopics({
        topics: [{ topic: 'location-updates', numPartitions: 2 }],
    });


    await admin.disconnect();
}

setup();