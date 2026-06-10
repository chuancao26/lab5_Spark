
import re
import os
from pyspark.sql import SparkSession

def process_inverted_index():
    spark = SparkSession.builder.appName("Gutenberg_InvertedIndex").getOrCreate()
    sc = spark.sparkContext
    
    rdd = sc.wholeTextFiles("hdfs:///user/hadoop/indice_invertido/input/*/*")
    
    def extract_words_and_docs(file_data):
        file_path, text = file_data
        filename = os.path.basename(file_path)

        words = re.findall(r'[a-z0-9]+', text.lower())
        
        unique_words = set(words)
        
        # Generar una lista de tuplas: (palabra, documento_origen)
        return [(word, filename) for word in unique_words]
    
    inverted_index = rdd.flatMap(extract_words_and_docs) \
                        .reduceByKey(lambda doc1, doc2: doc1 + ", " + doc2)
    
    inverted_index.saveAsTextFile("hdfs:///user/hadoop/indice_invertido/output")
    
    spark.stop()

if __name__ == "__main__":
    process_inverted_index()

