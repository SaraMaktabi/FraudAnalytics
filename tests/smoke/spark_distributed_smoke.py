from pyspark import SparkConf, SparkContext, TaskContext


conf = SparkConf().setAppName("fraudanalytics-distributed-smoke")
sc = SparkContext(conf=conf)


def task_observation(value):
    import socket

    return (socket.gethostname(), TaskContext.get().partitionId(), value)


try:
    observations = sc.parallelize(range(100), 4).map(task_observation).collect()
    hosts = sorted({host for host, _, _ in observations})
    print(f"SPARK_SMOKE_COUNT={len(observations)}")
    print(f"SPARK_SMOKE_EXECUTOR_HOSTS={hosts}")
    if len(observations) != 100 or not hosts:
        raise SystemExit("Distributed Spark smoke test failed")
finally:
    sc.stop()
