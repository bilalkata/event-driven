# Event Driven


## Docker Compose

```shell
docker compose up -d
```


## Kafka

```shell
docker exec -it broker kafka-console-producer --bootstrap-server broker:9092 --topic T1 
```

```shell
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic T1 
```

```shell
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic T2
```

```shell
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic T3 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```
