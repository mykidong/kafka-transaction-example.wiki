To achieve transactional processing in kafka, you have to consider producer-side transaction and consumer-side transaction.

In producer-side transaction, the proper transactional configuration properties have to be set to the producer, and the producer has to use kafka transaction API.

But the problem is consumer-side transaction. 
It is very hard to achieve exactly-once processing in consumer.
If you have to save processed results to external DB, the partition offsets also have to be saved to the same external DB. After that, these db transactions have to be committed at once.

In this example, I have used Kafka Client API.
Well, using Kafka Streams, you might achieve such exactly-once processing, but I have no idea howto.

# Transactional Kafka Producer
Transactional Kafka Producer sends Avro messages to Kafka, thus, avro schema has to be registered into Avro Schema Registry before.

The transactional properties of producer configuration look like this:
```
        // transaction properties.
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId); // unique transactional id.
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 600000);
```


The message key paritioner class is used to decide which partition of the topic messages will be sent to.
```
public class UserKeyPartitioner extends DefaultPartitioner {

    private static Logger log = LoggerFactory.getLogger(TransactionalConsumerRebalanceListener.class);

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        Object newKey = null;
        if (key != null) {
            UserKey userKey = (UserKey) key;
            newKey = userKey.getCustomerId();
            keyBytes = ((String) newKey).getBytes();
        }

        int partition = super.partition(topic, newKey, keyBytes, value, valueBytes, cluster);
        log.info("partition number [{}] for the customerId [{}] and events [{}]", Arrays.asList(partition, (key != null) ? ((UserKey) key).getCustomerId() : null, ((Events)value).toString()).toArray());

        return partition;
    }
}
```

To serialize the message, `UserKeySerializer` is used for the message key:
```
public class UserKeySerializer implements Serializer<UserKey> {
    private String encoding = "UTF8";

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        String propertyName = isKey ? "key.serializer.encoding" : "value.serializer.encoding";
        Object encodingValue = configs.get(propertyName);
        if (encodingValue == null)
            encodingValue = configs.get("serializer.encoding");
        if (encodingValue instanceof String)
            encoding = (String) encodingValue;
    }

    @Override
    public byte[] serialize(String topic, UserKey userKey) {
        try {
            if (userKey == null)
                return null;
            else
                return userKey.getCustomerId().getBytes(encoding);
        } catch (UnsupportedEncodingException e) {
            throw new SerializationException("Error when serializing string to byte[] due to unsupported encoding " + encoding);
        }
    }
}
```
, and `KafkaAvroSerializer` is used for the message value.

Now, sending messages with transactional kafka producer would look like this:
```
        // construct producer.
        KafkaProducer<UserKey, Events> producer = new KafkaProducer<>(props);

        // initiate transaction.
        producer.initTransactions();
        log.info("tx init...");
        try {
            // begin transaction.
            producer.beginTransaction();
            log.info("tx begun...");

            for(int i = 0; i < 20; i++) {
                Events events = new Events();
                events.setCustomerId("customer-id-" + (i % 5));
                events.setOrderInfo("some order info " + new Date().toString() + "-" + i);

                Date date = new Date();
                events.setEventTime(date.getTime());


                UserKey key = new UserKey(events.getCustomerId().toString(), date);


                // send messages.
                Future<RecordMetadata> response = producer.send(new ProducerRecord<UserKey, Events>(topic, key, events));
                log.info("message sent ... " + new Date().toString() + "-" + i);

                RecordMetadata recordMetadata = response.get();
                log.info("response - topic [{}], partition [{}], offset [{}]", Arrays.asList(recordMetadata.topic(), recordMetadata.partition(), recordMetadata.offset()).toArray());
            }

            // commit transaction.
            producer.commitTransaction();
            log.info("tx committed...");

        } catch (KafkaException e) {
            // For all other exceptions, just abort the transaction and try again.
            producer.abortTransaction();
        }

        // close producer.
        producer.close();
```

Please, see the complete code for this transactional kafka producer: https://github.com/mykidong/kafka-transaction-example/blob/master/src/test/java/mykidong/kafka/TransactionalProducer.java


# Transactional Kafka Consumer
The transactional Consumer consumes avro messages from the topic.

The consumed messages will be processed, and the processed result will be saved to DB, where the offset with the consumer group id, topic and partition will be also saved to the same DB, and finally db transaction will be committed.

When the consumer is restarted, the consume will look up the offset from DB first, and the consume will seek to this offset from the assigned partition of the topic.

Let's see transactional properties of the consumer configuration:
```
        // transaction properties.
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
```

To control consumer on consumer rebalancing, `TransactionalConsumerRebalanceListener` is used:
```
public class TransactionalConsumerRebalanceListener<K, V> implements ConsumerRebalanceListener {

    private static Logger log = LoggerFactory.getLogger(TransactionalConsumerRebalanceListener.class);

    private AbstractConsumerHandler<K, V> consumeHandler;

    public TransactionalConsumerRebalanceListener(AbstractConsumerHandler<K, V> consumeHandler)
    {
        this.consumeHandler = consumeHandler;
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> collection) {
        // commit db transaction for saving records and offsets to db.
        this.consumeHandler.commitDBTransaction();
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> topicPartitions) {
        for(TopicPartition topicPartition : topicPartitions)
        {
            // get offset from db and let consumer seek to this offset.
            String groupId = this.consumeHandler.groupId;
            long offset = this.consumeHandler.getOffsetFromDB(groupId, topicPartition);
            this.consumeHandler.getConsumer().seek(topicPartition, offset);

            log.info("in rebalance listener, consumer seek to the offset [{}] with groupId [{}], topic [{}] and parition [{}]", Arrays.asList(offset, groupId, topicPartition.topic(), topicPartition.partition()).toArray());
        }
    }
}
```

To achieve exactly once processing in consumer, the consumer would be run like this:
```
         try {
            // consumer subscribe with consumer rebalance listener.
            consumer.subscribe(Arrays.asList(topic), new TransactionalConsumerRebalanceListener(this));
            consumer.poll(0);

            // When the consumer first starts, after we subscribed to topics, we call poll()
            // once to make sure we join a consumer group and get assigned partitions and
            // then we immediately seek() to the correct offset in the partitions we are assigned
            // to. Keep in mind that seek() only updates the position we are consuming from,
            // so the next poll() will fetch the right messages.
            for (TopicPartition topicPartition : this.consumer.assignment()) {
                long offset = getOffsetFromDB(groupId, topicPartition);
                consumer.seek(topicPartition, offset);
                log.info("consumer seek to the offset [{}] with groupId [{}], topic [{}] and parition [{}]", Arrays.asList(offset, groupId, topicPartition.topic(), topicPartition.partition()).toArray());
            }


            while (true) {
                // if wakeupCalled flag set to true, throw WakeupException to exit, before that flushing message by producer
                // and offsets committed by consumer will occur.
                if (this.wakeupCalled) {
                    throw new WakeupException();
                }

                ConsumerRecords<String, Events> records = consumer.poll(100);
                if(!records.isEmpty()) {
                    for (ConsumerRecord<String, Events> record : records) {
                        String key = record.key();
                        GenericRecord genericRecord = record.value();
                        Events events = convertGenericToSpecificRecord(genericRecord);

                        log.info("key: [" + key + "], events: [" + events.toString() + "], topic: [" + record.topic() + "], partition: [" + record.partition() + "], offset: [" + record.offset() + "]");

                        // process events.
                        processEvents(events);

                        // an action involved in this db transaction.

                        // NOTE: if consumers run with difference group id, avoid saving duplicated events to db.
                        saveEventsToDB(events);

                        // another action involved in this db transaction.
                        saveOffsetsToDB(groupId, record.topic(), record.partition(), record.offset());
                    }

                    commitDBTransaction();
                }
            }

        } catch (WakeupException e) {

        } finally {
            commitDBTransaction();
            this.consumer.close();
        }
```

There are two types of transactional consumers in this example.
* The consumer is assigned to the specific partition with the unique group id: https://github.com/mykidong/kafka-transaction-example/blob/master/src/main/java/mykidong/kafka/TransactionalAssignedConsumerMain.java
* The consumer can be assigned to the multiple partitions: https://github.com/mykidong/kafka-transaction-example/blob/master/src/main/java/mykidong/kafka/TransactionalConsumerMain.java


