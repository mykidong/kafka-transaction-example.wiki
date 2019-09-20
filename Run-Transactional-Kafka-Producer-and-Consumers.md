This is an example to show Kafka Transaction.

In this example, it will be found how to send transactional messages by kafka producer and consume messages from the topic by kafka consumers for exactly once processing.

# Prerequisites
## Install JDK
JDK 1.8 installed.

## Install Maven
Maven 3.x installed.

## Install Kafka
Assumed that Kafka is installed on your machine.
If not, please install Confluent Platform from here: https://www.confluent.io/download/

## Install MysQL
If MySQL is not installed on your machine, follow the listing to install on CentOS 7 like this:
```
# yum repo.
sudo wget http://repo.mysql.com/mysql-community-release-el7-5.noarch.rpm;
sudo rpm -ivh mysql-community-release-el7-5.noarch.rpm;
 
sudo yum install mysql-server -y;
 
sudo systemctl start mysqld;
 
sudo yum install mysql-connector-java -y;
```
## Create User and Tables
Create mysql user, database and tables.
```
# connect mysql via client.
mysql -u root -p;

# create db user. 
CREATE USER 'mykidong'@'%' IDENTIFIED BY 'icarus';
GRANT ALL PRIVILEGES ON *.* TO 'mykidong'@'%' WITH GRANT OPTION;
flush privileges;
 
CREATE USER 'mykidong'@'localhost' IDENTIFIED BY 'icarus';
GRANT ALL PRIVILEGES ON *.* TO 'mykidong'@'localhost' WITH GRANT OPTION;
flush privileges;
  
CREATE USER 'mykidong'@'amaster.example.com' IDENTIFIED BY 'icarus';
GRANT ALL PRIVILEGES ON *.* TO 'mykidong'@'amaster.example.com' WITH GRANT OPTION;
flush privileges;


# drop database.
DROP DATABASE kafkatx;

# create db and user.
CREATE DATABASE kafkatx;

use kafkatx;

CREATE TABLE `offset` (	
    `group_id` VARCHAR(255),
	`topic` VARCHAR(255),
	`partition` INT,
	`offset` BIGINT,
	PRIMARY KEY (`group_id`, `topic`, `partition`)
);

create table `record` (
  `rid` int(11) NOT NULL AUTO_INCREMENT,
  `customer_id` VARCHAR(50) NOT NULL,
  `record` VARCHAR(400) NOT NULL,
  `when` bigint NOT NULL,
  PRIMARY KEY (`rid`)
);
```

# Run Kafka
To run this example, the following kafka components have to be run on your machine.

Move to the confluent platform installed directory, and follow the next instructions.

## Run Zookeeper
```
bin/zookeeper-server-start etc/kafka/zookeeper.properties
```

## Run Kafka
```
bin/kafka-server-start etc/kafka/server.properties
```

## Run Schema Registry
```
bin/schema-registry-start etc/schema-registry/schema-registry.properties
```

# Build Source.
You have to build this example before to run it like this:
```
mvn -e -DskipTests=true clean install;
```

# Register Avro Schema for the topic
Avro schema for the topic 'test-events' has to be registered to the schema registry like this:

```
mvn -e -Dtest=KafkaSchemaRegistryHandler#registerSubject -Durl=http://amaster:8081 -Dtopic=test-events -DschemaPath=./target/classes/META-INF/avro/events/events.avsc test;
```

# Create Topic
Topic 'test-events' can be created with the following command.
```
bin/kafka-topics --create --zookeeper amaster:2181 --topic test-events --replication-factor 1 --partitions 3 --config cleanup.policy=delete;
```

# Run Transactional Producer and Consumers

## Run Transactional Producer
```
# run transactional producer with unique transactional id 'producer-1'.
mvn -e -Dtest=TransactionalProducer#produce -Dbrokers=amaster.example.com:9092 -Dtopic=test-events -Dregistry=http://amaster.example.com:8081 -DtransactionalId=producer-1 test;
```

## Run Consumer for exactly once processing

Run the consumer assigned to the specific partition:
```
# run transactional assigned consumer for partition '0' with group id 'group-part0'
mvn -e -Dtest=TransactionalAssignedConsumerTest -Dbrokers=amaster.example.com:9092 -Dtopic=test-events -Dpartition=0 -Dregistry=http://amaster.example.com:8081 -DgroupId=group-part0 test;

# run transactional assigned consumer for partition '1' with group id 'group-part1'
mvn -e -Dtest=TransactionalAssignedConsumerTest -Dbrokers=amaster.example.com:9092 -Dtopic=test-events -Dpartition=1 -Dregistry=http://amaster.example.com:8081 -DgroupId=group-part1 test;

# # run transactional assigned consumer for partition '2' with group id 'group-part2'
mvn -e -Dtest=TransactionalAssignedConsumerTest -Dbrokers=amaster.example.com:9092 -Dtopic=test-events -Dpartition=2 -Dregistry=http://amaster.example.com:8081 -DgroupId=group-part2 test;
```

Run the consumer assigned to the multiple partitions:
```
# run transactional consumer.
mvn -e -Dtest=TransactionalConsumerTest -Dbrokers=amaster.example.com:9092 -Dtopic=test-events -Dregistry=http://amaster.example.com:8081 -DgroupId=group-test test;
```
