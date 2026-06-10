from pyspark.sql import SparkSession
from pyspark.sql.functions import year

def process_taxi_data():
    spark = SparkSession.builder \
        .appName("NYC_Taxi_Direct_SQL") \
        .getOrCreate()
    
    print("=== LEYENDO PARQUET DIRECTAMENTE DESDE HDFS ===")
    df = spark.read.parquet("hdfs:///nyc_taxi/raw/*.parquet")
    
    df.createOrReplaceTempView("taxi_trips")
    
    print("=== EJECUTANDO CONSULTAS ANALITICAS ===")
    
    print("1. Total de viajes registrados:")
    spark.sql("SELECT COUNT(*) as total_viajes FROM taxi_trips").show()
    
    print("2. Promedio de distancia por viaje (millas):")
    spark.sql("SELECT AVG(trip_distance) as promedio_distancia FROM taxi_trips").show()
    
    print("3. Top 5 horas con mayor tráfico de pasajeros:")
    spark.sql("""
        SELECT HOUR(tpep_pickup_datetime) as hora, COUNT(*) as total_viajes 
        FROM taxi_trips 
        GROUP BY hora 
        ORDER BY total_viajes DESC 
        LIMIT 5
    """).show()
    
    print("4. Distribución de métodos de pago:")
    spark.sql("""
        SELECT payment_type, COUNT(*) as cantidad 
        FROM taxi_trips 
        GROUP BY payment_type 
        ORDER BY cantidad DESC
    """).show()
    
    print("5. Los 10 viajes más costosos registrados:")
    spark.sql("""
        SELECT tpep_pickup_datetime, trip_distance, total_amount 
        FROM taxi_trips 
        ORDER BY total_amount DESC 
        LIMIT 10
    """).show(truncate=False)
    
    print("6. Evolución del total de viajes año por año (2018-2024):")
    spark.sql("""
        SELECT YEAR(tpep_pickup_datetime) as anio, COUNT(*) as total_viajes 
        FROM taxi_trips 
        GROUP BY anio 
        ORDER BY anio
    """).show()
    
    spark.stop()

if __name__ == "__main__":
    process_taxi_data()



