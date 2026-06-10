import re
from pyspark.sql import SparkSession

def process_wordcount():
    spark = SparkSession.builder.appName("Gutenberg_WordCount").getOrCreate()
    sc = spark.sparkContext
    
    # Leer el corpus desde HDFS
    lines = sc.textFile("hdfs:///wordcount/input/gutenberg_corpus.txt")
    
    counts = lines.flatMap(lambda line: re.findall(r'[a-z0-9]+', line.lower())) \
                  .map(lambda word: (word, 1)) \
                  .reduceByKey(lambda a, b: a + b)
    
    counts.saveAsTextFile("hdfs:///wordcount/output")
    
    spark.stop()

if __name__ == "__main__":
    process_wordcount()

