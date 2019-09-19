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

Please, see the complete code for this transactional kafka producer: 


