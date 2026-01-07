import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.sql.functions import col, avg, max, min, count, substring, hour
from pyspark.sql.types import DoubleType, IntegerType, StructType
from awsglue.dynamicframe import DynamicFrame

def main():
    """
    Procesa los datos de tráfico y calcula estadísticas mensuales:
    - Velocidad promedio del mes
    - Velocidad máxima del mes
    - Congestión promedio del mes
    - Número de vehículos promedio del mes
    """
    
    # Obtener parámetros
    args = getResolvedOptions(sys.argv, ['database', 'table', 'output_path'])
    database = args['database']
    table = args['table']
    output_path = args['output_path']
    
    print(f"Iniciando análisis mensual de tráfico")
    print(f"Base de datos: {database}")
    print(f"Tabla: {table}")
    print(f"Salida: {output_path}")
    
    # Inicializar contextos
    sc = SparkContext()
    glueContext = GlueContext(sc)
    
    #leemos datos del catálogo de Glue
    dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
        database=database,
        table_name=table
    )
    
    df = dynamic_frame.toDF()
    
    print("Esquema original:")
    df.printSchema()
    
    #campos basados en la estructura detectada.
    velocidad_type = df.schema["velocidad"].dataType
    num_vehiculos_type = df.schema["num_vehiculos"].dataType
    congestion_type = df.schema["congestion"].dataType
    tiempo_espera_type = df.schema["tiempo_espera"].dataType

    df_clean = df.select(
        col("sensor_id"),
        col("ciudad"),
        col("avenida"),
        (col("velocidad").getField("double") if isinstance(velocidad_type, StructType) else col("velocidad")).cast(DoubleType()).alias("velocidad"),
        (col("num_vehiculos").getField("int") if isinstance(num_vehiculos_type, StructType) else col("num_vehiculos")).cast(IntegerType()).alias("num_vehiculos"),
        (col("congestion").getField("double") if isinstance(congestion_type, StructType) else col("congestion")).cast(DoubleType()).alias("congestion"),
        (col("tiempo_espera").getField("double") if isinstance(tiempo_espera_type, StructType) else col("tiempo_espera")).cast(DoubleType()).alias("tiempo_espera"),
        col("timestamp")
    )
    
    df = df_clean
    
    print(f"Registros leídos: {df.count()}")
    
    # Extraer año-mes del timestamp (YYYY-MM)
    df = df.withColumn("mes", substring(col("timestamp"), 1, 7))
    
    # Calcular estadísticas mensuales por ciudad y avenida
    df_mensual = df.groupBy("mes", "ciudad", "avenida") \
        .agg(
            avg("velocidad").alias("velocidad_promedio"),
            max("velocidad").alias("velocidad_maxima"),
            min("velocidad").alias("velocidad_minima"),
            avg("congestion").alias("congestion_promedio"),
            avg("num_vehiculos").alias("vehiculos_promedio"),
            avg("tiempo_espera").alias("tiempo_espera_promedio"),
            count("*").alias("num_lecturas")
        ) \
        .orderBy("mes", "ciudad", "avenida")
    
    print(f"Registros agregados: {df_mensual.count()}")
    
    output_frame = DynamicFrame.fromDF(df_mensual, glueContext, "output")
    
    #guardar en S3 como Parquet particionado por mes y ciudad
    glueContext.write_dynamic_frame.from_options(
        frame=output_frame,
        connection_type="s3",
        connection_options={
            "path": output_path,
            "partitionKeys": ["mes", "ciudad"]
        },
        format="parquet",
        format_options={"compression": "snappy"}
    )
    
    print(f"Análisis mensual de tráfico completado y guardado en {output_path}")

if __name__ == "__main__":
    main()
