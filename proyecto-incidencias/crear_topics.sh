KT="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

$KT --create --if-not-exists --topic alertas-dispositivos   --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic incidencias-creadas    --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic incidencias-estado     --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic encuestas-satisfaccion --partitions 1 --replication-factor 1

$KT --create --if-not-exists --topic alertas-sla            --partitions 1 --replication-factor 1

echo "Topics creados:"
$KT --list