"""A recreated topic reuses offsets. Run only against the disposable test broker."""

import sys
from tempfile import TemporaryDirectory
import time

from pyspark.sql import SparkSession

from bronze_ingest import assert_topic_continues, to_bronze
from test_pipeline import require_test_broker


def test_topic_recreated(broker):
    require_test_broker(broker)
    spark = SparkSession.builder.appName("nexa-topic-recreated-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    jvm = spark._jvm
    properties = jvm.java.util.Properties()
    properties.setProperty("bootstrap.servers", broker)
    admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(properties)

    def create(topic):
        # Deletion finishes in the background, so the name can stay taken briefly.
        for _ in range(30):
            try:
                admin.createTopics([jvm.org.apache.kafka.clients.admin.NewTopic(
                    topic, 1, jvm.java.lang.Short("1")
                )]).all().get()
                return
            except Exception as error:
                if "TopicExistsException" not in str(error):
                    raise
                time.sleep(1)
        raise AssertionError(f"{topic} was not created")

    def recreate(topic):
        admin.deleteTopics([topic]).all().get()
        create(topic)

    def records_before(offset):
        # Py4J cannot tell the static beforeOffset(long) from the instance getter.
        new_array = spark.sparkContext._gateway.new_array
        types, arguments = new_array(jvm.java.lang.Class, 1), new_array(jvm.java.lang.Object, 1)
        types[0], arguments[0] = jvm.java.lang.Long.TYPE, offset
        records = jvm.org.apache.spark.util.Utils.classForName(
            "org.apache.kafka.clients.admin.RecordsToDelete", True, False)
        return records.getMethod("beforeOffset", types).invoke(None, arguments)

    def publish(topic, label, count):
        (spark.range(count, numPartitions=1)
         .selectExpr("'resource' AS key", f"concat('{label}-', id) AS value")
         .write.format("kafka").option("kafka.bootstrap.servers", broker)
         .option("topic", topic).save())

    def save_bronze(topic, path):
        (to_bronze(spark.read.format("kafka").option("kafka.bootstrap.servers", broker)
                   .option("subscribe", topic).load())
         .write.format("delta").mode("append").save(path))

    def rejected(topic, path):
        try:
            assert_topic_continues(spark, broker, topic, path)
        except RuntimeError as error:
            assert "recreated" in str(error) and topic in str(error), error
            return True
        return False

    try:
        with TemporaryDirectory(prefix="nexa-topic-") as root:
            same, longer, shorter = "nexa.test.same", "nexa.test.longer", "nexa.test.shorter"
            for topic in (same, longer, shorter):
                create(topic)
                assert not rejected(topic, f"{root}/{topic}"), "First start has nothing to compare"
                publish(topic, "original", 5)
                save_bronze(topic, f"{root}/{topic}")
                assert not rejected(topic, f"{root}/{topic}"), "Restart without new events"

            publish(same, "later", 5)
            assert not rejected(same, f"{root}/{same}"), "Restart with new events"

            # Kafka's retention can expire the saved event. That is not a new topic.
            partition = jvm.org.apache.kafka.common.TopicPartition(same, 0)
            admin.deleteRecords({partition: records_before(7)}).all().get()
            assert not rejected(same, f"{root}/{same}"), "Expired event"

            recreate(longer)
            publish(longer, "replacement", 9)
            assert rejected(longer, f"{root}/{longer}"), "Events 0 to 4 would be skipped silently"

            recreate(shorter)
            publish(shorter, "replacement", 2)
            assert rejected(shorter, f"{root}/{shorter}"), "Spark would save an impossible offset"
    finally:
        admin.close()
        spark.stop()


if __name__ == "__main__":
    test_topic_recreated(sys.argv[1])
    print("NEXA_TOPIC_RECREATED_TEST_OK")
