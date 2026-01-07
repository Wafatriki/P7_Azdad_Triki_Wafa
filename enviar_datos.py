import boto3
import json
import time
from datetime import datetime

# CONFIGURACIÓN
STREAM_NAME = 'iot-traffic-stream'
REGION = 'us-east-1'
INPUT_FILE = 'datos_sensores.json'

kinesis = boto3.client('kinesis', region_name=REGION)

def cargar_datos(archivo):
    """Lee los datos del archivo JSON"""
    with open(archivo, 'r', encoding='utf-8') as f:
        return json.load(f)

def enviar_a_kinesis():
    """Envía los datos de tráfico a Kinesis"""
    datos = cargar_datos(INPUT_FILE)
    sensores = datos.get('sensores', [])
    
    print(f"[INFO] Iniciando envio de datos de trafico al stream: {STREAM_NAME}")
    print(f"[INFO] Total de lecturas a enviar: {len(sensores)}\n")
    
    registros_enviados = 0
    
    for lectura in sensores:
        # Preparar el mensaje
        mensaje = {
            'sensor_id': lectura['sensor_id'],
            'ciudad': lectura['ciudad'],
            'avenida': lectura['avenida'],
            'velocidad': lectura['velocidad'],
            'num_vehiculos': lectura['num_vehiculos'],
            'congestion': lectura['congestion'],
            'tiempo_espera': lectura['tiempo_espera'],
            'timestamp': lectura['timestamp'],
            'timestamp_envio': datetime.now().isoformat()
        }
        
        # Enviar a Kinesis
        respuesta = kinesis.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(mensaje, ensure_ascii=False),
            PartitionKey=lectura['ciudad']  # Agrupamos por ciudad
        )
        
        registros_enviados += 1
        print(f"[OK] Enviado: {lectura['ciudad']} - {lectura['avenida']} - Vel: {lectura['velocidad']}km/h - Vehiculos: {lectura['num_vehiculos']}")
        print(f"     Congestion: {lectura['congestion']}% | Espera: {lectura['tiempo_espera']}min | Shard: {respuesta['ShardId']}")
        
        # Pausa para simular datos en tiempo real
        time.sleep(0.1)
    
    print(f"\n[DONE] Proceso completado. Total enviados: {registros_enviados} registros de trafico")

if __name__ == '__main__':
    enviar_a_kinesis()
