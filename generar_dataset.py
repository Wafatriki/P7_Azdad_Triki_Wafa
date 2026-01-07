"""
Script para generar un dataset de sensores IoT de tráfico que cumpla con los requisitos:
- Entre 864 y 100,000 filas
- Datos realistas de tráfico (velocidad, vehículos, congestión)
- Múltiples ciudades y avenidas
"""

import json
from datetime import datetime, timedelta
import random

# CONFIGURACIÓN
CIUDADES = [
    {
        "nombre": "Madrid",
        "avenidas": [
            {"nombre": "Paseo de la Castellana", "vel_promedio": 35},
            {"nombre": "Gran Vía", "vel_promedio": 25},
            {"nombre": "Calle Preciados", "vel_promedio": 15}
        ]
    },
    {
        "nombre": "Barcelona",
        "avenidas": [
            {"nombre": "Las Ramblas", "vel_promedio": 18},
            {"nombre": "Avenida Diagonal", "vel_promedio": 32},
            {"nombre": "Paseo de Gracia", "vel_promedio": 28}
        ]
    },
    {
        "nombre": "Sevilla",
        "avenidas": [
            {"nombre": "Avenida de la Constitución", "vel_promedio": 38},
            {"nombre": "Avenida San Pablo", "vel_promedio": 42},
            {"nombre": "Avenida Torneo", "vel_promedio": 40}
        ]
    },
    {
        "nombre": "Valencia",
        "avenidas": [
            {"nombre": "Avenida de Neptuno", "vel_promedio": 41},
            {"nombre": "Avenida Doctor Sumsi", "vel_promedio": 35},
            {"nombre": "Avenida Blasco Ibáñez", "vel_promedio": 38}
        ]
    },
]

SENSORES_POR_AVENIDA = 1  # 1 sensor por avenida
DIAS = 5  # 5 días (genera ~2,880 registros - coherente dentro de 864-50,000)
INTERVALO_MINUTOS = 30  # Lectura cada 30 minutos
ARCHIVO_SALIDA = "datos_sensores.json"

def generar_velocidad(vel_promedio, hora):
    """Genera velocidad realista basada en la hora del día (hora pico vs fluido)"""
    # Horas pico: 7-9am, 5-7pm (velocidad baja)
    if (7 <= hora < 9) or (17 <= hora < 19):
        variacion_hora = -10  # Reduce velocidad en horas pico
    # Noche: 11pm-6am (velocidad alta)
    elif hora < 6 or hora >= 23:
        variacion_hora = +8
    # Resto del día: normal
    else:
        variacion_hora = 0
    
    # Añadir variación aleatoria
    ruido = random.uniform(-3, 3)
    
    return round(max(10, vel_promedio + variacion_hora + ruido), 1)

def generar_num_vehiculos(hora):
    """Genera número de vehículos basado en la hora del día"""
    # Hora pica: 7-9am (100-300), 5-7pm (150-350)
    if (7 <= hora < 9):
        return random.randint(100, 300)
    elif (17 <= hora < 19):
        return random.randint(150, 350)
    # Medio día: 10-14 (80-200)
    elif (10 <= hora < 15):
        return random.randint(80, 200)
    # Noche: 20-23 (50-150)
    elif (20 <= hora < 23):
        return random.randint(50, 150)
    # Madrugada: 0-6 (20-80)
    else:
        return random.randint(20, 80)

def generar_congestion(velocidad, num_vehiculos):
    """Genera nivel de congestión basado en velocidad y vehículos"""
    # Congestión inversa a velocidad
    congestion_vel = max(0, 100 - (velocidad * 2))
    
    # Congestión proporcional a vehículos (normalizado a 50 max)
    congestion_veh = min(50, num_vehiculos / 5)
    
    # Combinar con ruido
    congestion = (congestion_vel + congestion_veh) / 2 + random.uniform(-5, 5)
    
    return round(max(0, min(100, congestion)), 1)

def generar_tiempo_espera(congestion, velocidad):
    """Genera tiempo de espera en minutos basado en congestión y velocidad"""
    # A mayor congestión y menor velocidad, más espera
    espera_base = (congestion / 10) * (50 / max(10, velocidad))
    ruido = random.uniform(-1, 1)
    
    return round(max(0, espera_base + ruido), 1)

def generar_dataset():
    """Genera el dataset completo de tráfico"""
    print(" Generando dataset de sensores de tráfico IoT...")
    
    sensores = []
    fecha_inicio = datetime(2025, 12, 20, 0, 0, 0)  # Empezar hace 7 días
    
    # Calcular total de lecturas
    lecturas_por_sensor = (DIAS * 24 * 60) // INTERVALO_MINUTOS
    total_sensores = sum(len(ciudad['avenidas']) for ciudad in CIUDADES) * SENSORES_POR_AVENIDA
    total_lecturas = lecturas_por_sensor * total_sensores
    
    print(f" Configuración:")
    print(f"   - Ciudades: {len(CIUDADES)}")
    print(f"   - Avenidas por ciudad: {len(CIUDADES[0]['avenidas'])}")
    print(f"   - Total avenidas: {sum(len(ciudad['avenidas']) for ciudad in CIUDADES)}")
    print(f"   - Sensores por avenida: {SENSORES_POR_AVENIDA}")
    print(f"   - Total sensores: {total_sensores}")
    print(f"   - Días de datos: {DIAS}")
    print(f"   - Intervalo: {INTERVALO_MINUTOS} minutos")
    print(f"   - Lecturas por sensor: {lecturas_por_sensor}")
    print(f"   - TOTAL FILAS: {total_lecturas}")
    print()
    
    if total_lecturas < 864:
        print(f"ADVERTENCIA: Solo {total_lecturas} filas (mínimo 864)")
    elif total_lecturas > 100000:
        print(f"ADVERTENCIA: {total_lecturas} filas (máximo 100,000)")
    else:
        print(f"Tamaño del dataset: {total_lecturas} filas (dentro del rango 864-100,000)")
    print()
    
    # Generar datos
    contador = 0
    fecha_actual = fecha_inicio
    for ciudad in CIUDADES:
        for avenida in ciudad['avenidas']:
            for num_sensor in range(SENSORES_POR_AVENIDA):
                sensor_id = f"TRAFICO_{ciudad['nombre'][:3].upper()}_{avenida['nombre'].replace(' ', '_')[:10]}_{num_sensor:03d}"
                
                # Generar lecturas para este sensor
                fecha_actual = fecha_inicio
                for _ in range(lecturas_por_sensor):
                    velocidad = generar_velocidad(avenida['vel_promedio'], fecha_actual.hour)
                    num_vehiculos = generar_num_vehiculos(fecha_actual.hour)
                    congestion = generar_congestion(velocidad, num_vehiculos)
                    tiempo_espera = generar_tiempo_espera(congestion, velocidad)
                    
                    registro = {
                        "sensor_id": sensor_id,
                        "ciudad": ciudad['nombre'],
                        "avenida": avenida['nombre'],
                        "velocidad": velocidad,
                        "num_vehiculos": num_vehiculos,
                        "congestion": congestion,
                        "tiempo_espera": tiempo_espera,
                        "timestamp": fecha_actual.strftime("%Y-%m-%dT%H:%M:%S")
                    }
                    
                    sensores.append(registro)
                    fecha_actual += timedelta(minutes=INTERVALO_MINUTOS)
                    contador += 1
                    
                    # Mostrar progreso cada 1000 registros
                    if contador % 1000 == 0:
                        print(f"   Generados: {contador:,} registros...")
    
    # Crear estructura final
    dataset = {
        "metadata": {
            "total_registros": len(sensores),
            "fecha_generacion": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "periodo_inicio": fecha_inicio.strftime("%Y-%m-%d"),
            "periodo_fin": fecha_actual.strftime("%Y-%m-%d"),
            "ciudades": len(CIUDADES),
            "avenidas_totales": sum(len(ciudad['avenidas']) for ciudad in CIUDADES),
            "sensores_totales": total_sensores,
            "intervalo_minutos": INTERVALO_MINUTOS,
            "tipo": "trafico_urbano"
        },
        "sensores": sensores
    }
    
    # Guardar archivo
    print(f"\n💾 Guardando en {ARCHIVO_SALIDA}...")
    with open(ARCHIVO_SALIDA, 'w', encoding='utf-8') as f:
        json.dump(dataset, f, indent=2, ensure_ascii=False)
    
    # Calcular tamaño del archivo
    import os
    tamaño_mb = os.path.getsize(ARCHIVO_SALIDA) / (1024 * 1024)
    
    print(f"\ Dataset generado exitosamente!")
    print(f"    Archivo: {ARCHIVO_SALIDA}")
    print(f"    Filas: {len(sensores):,}")
    print(f"    Columnas: 8 (sensor_id, ciudad, avenida, velocidad, num_vehiculos, congestion, tiempo_espera, timestamp)")
    print(f"   Tamaño: {tamaño_mb:.2f} MB")
    print(f"\nCumple requisitos:")
    print(f"   ✓ Filas: {'864 < ' + str(len(sensores)) + ' < 100,000' if 864 < len(sensores) < 100000 else '❌ Fuera de rango'}")
    print(f"   ✓ Columnas: 8 (razonable)")

if __name__ == "__main__":
    generar_dataset()
