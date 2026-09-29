 Flink is streaming first and leaning towards batch.
Spark is batch first and working towards streaming.

In most cases, you need to work on fine tuning what window size is right for your use case. What to do with late arriving data? Once you are in production with either, both will work for most use cases.

Reasons to choose Spark:

    Nice DSL, Scala support

    Easier to learn (I took a few weeks to be conversant in Flink, you can learn spark in a day)

    Does not need a cluster at all if running inside Kubernetes

Reasons to choose Flink:

    Powerful Streaming support

    Has Operator for Kubernetes

    Flink and Kafka for Data lakehouse is popular.

    Kafka team is doing videos on this - Proves that they are not trying to sell KSQL or Kafka Streams.

The reason I got into flink was because it was able to solve my issues around continuous stream processing. Kafka steams is great but it's hard to manage. 
Mostly in cost of machines. Flink scales up and down quite a bit more easily than spark (in my experience). And tends to do more work on a given CPU. 

Streaming Data lakehouse would be built using kafka, flink and iceberg. This could be one of the reasons Databricks acquired tabular.

My decision process:
Go with Flink if you have many people from API dev background, else go with Spark.
Go with Flink if you want to have event driven architecture everywhere (so you replace Data and Event Handler with single Flink solution)

Go with Spark if you need nice developer experience
Go with Spark if you intend to use Delta Lake or Iceberg now
Go with Spark if you have tons of batch activities.

Or use both - write in beam and run with either. 
