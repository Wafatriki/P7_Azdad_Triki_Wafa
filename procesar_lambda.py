import json
import base64
from datetime import datetime

def lambda_handler(event, context):
    """
    Función Lambda que procesa los datos de tráfico desde Kinesis
    y los prepara para guardar en S3 con Firehose
    """
    output = []
    
    for record in event['records']:
        # decodificar los datos que vienen de Kinesis
        payload = base64.b64decode(record['data']).decode('utf-8')
        datos = json.loads(payload)
        
        # Añadir información de procesamiento
        datos['procesado_en'] = datetime.now().isoformat()
        
        # extraer la fecha para crear particiones
        fecha_sensor = datos['timestamp'][:10] 
        
        # Validar congestión y velocidad 
        if datos['congestion'] > 85:
            datos['alerta'] = 'CONGESTION_CRITICA'
        elif datos['congestion'] > 70:
            datos['alerta'] = 'CONGESTION_ALTA'
        elif datos['velocidad'] < 15:
            datos['alerta'] = 'VELOCIDAD_BAJA'
        else:
            datos['alerta'] = 'NORMAL'
        
        # Preparar el registro de salida
        output_record = {
            'recordId': record['recordId'],
            'result': 'Ok',
            'data': base64.b64encode((json.dumps(datos, ensure_ascii=False) + '\n').encode('utf-8')).decode('utf-8'),
            'metadata': {
                'partitionKeys': {
                    'fecha': fecha_sensor,
                    'ciudad': datos['ciudad'],
                    'avenida': datos['avenida']
                }
            }
        }
        output.append(output_record)
    
    return {'records': output}
