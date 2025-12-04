"""
ELT Pipeline para Análisis de Transporte Público
Versión simplificada que crea la conexión automáticamente
Arquitectura ELT: Extract → Load (Raw) → Transform (SQL en BD)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import logging
import os
from sqlalchemy import create_engine

# Configuración por defecto del DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Definir el DAG
dag = DAG(
    'transporte_publico_elt',
    default_args=default_args,
    description='Pipeline ELT para análisis de transporte público - Arquitectura ELT',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['transport', 'elt', 'social'],
)

# Rutas para almacenar datos
DATA_DIR = '/opt/airflow/data'
RAW_DIR = f'{DATA_DIR}/raw'
ANALYTICS_DIR = f'{DATA_DIR}/analytics'
RAW_FILE = f'{RAW_DIR}/raw_transport_data.csv'
ANALYTICS_FILE = f'{ANALYTICS_DIR}/analytics_transport_data.parquet'

# Conexión directa a Postgres (sin usar Hook)
POSTGRES_CONN = "postgresql+psycopg2://airflow:airflow@postgres:5432/airflow"


def extract_data(**context):
    """
    EXTRACT: Genera datos sintéticos de transporte público
    NO realiza ninguna transformación - datos completamente crudos
    """
    try:
        logging.info("🔵 FASE EXTRACT: Iniciando extracción de datos crudos...")
        
        # Crear directorios si no existen
        os.makedirs(RAW_DIR, exist_ok=True)
        os.makedirs(ANALYTICS_DIR, exist_ok=True)
        
        # Configuración de datos sintéticos
        np.random.seed(int(datetime.now().timestamp()))
        n_records = 5000
        
        # Definir rutas de autobús
        routes = ['Ruta 1 - Centro', 'Ruta 2 - Norte', 'Ruta 3 - Sur', 
                  'Ruta 4 - Este', 'Ruta 5 - Oeste', 'Ruta 6 - Express']
        
        # Generar timestamp
        end_date = datetime.now()
        start_date = end_date - timedelta(days=7)
        timestamps = pd.date_range(start=start_date, end=end_date, periods=n_records)
        
        # Generar datos COMPLETAMENTE CRUDOS (con problemas intencionales)
        data = {
            'timestamp': timestamps,
            'ruta': np.random.choice(routes, n_records),
            'numero_bus': np.random.randint(100, 200, n_records),
            'pasajeros_subieron': np.random.poisson(8, n_records),
            'pasajeros_bajaron': np.random.poisson(6, n_records),
            'capacidad_maxima': np.random.choice([40, 50, 60], n_records),
            'hora_programada': timestamps,
            'temperatura_exterior': np.random.normal(25, 5, n_records),
            'latitud': np.random.uniform(20.9, 21.1, n_records),
            'longitud': np.random.uniform(-89.7, -89.5, n_records),
        }
        
        df = pd.DataFrame(data)
        
        # Calcular hora real con retrasos
        df['hora_real'] = df['hora_programada'] + pd.to_timedelta(
            np.random.exponential(2, n_records), unit='m'
        )
        
        # IMPORTANTE: Introducir problemas de calidad de datos
        # 1. Valores faltantes
        missing_indices = np.random.choice(df.index, 80, replace=False)
        df.loc[missing_indices[:30], 'pasajeros_subieron'] = np.nan
        df.loc[missing_indices[30:50], 'temperatura_exterior'] = np.nan
        df.loc[missing_indices[50:80], 'pasajeros_bajaron'] = np.nan
        
        # 2. Duplicados
        duplicates = df.sample(40)
        df = pd.concat([df, duplicates], ignore_index=True)
        
        # 3. Valores negativos (errores de sensor)
        error_indices = np.random.choice(df.index, 20, replace=False)
        df.loc[error_indices, 'pasajeros_bajaron'] = -1
        
        # 4. Outliers extremos
        outlier_indices = np.random.choice(df.index, 15, replace=False)
        df.loc[outlier_indices, 'temperatura_exterior'] = 999
        
        # Guardar datos CRUDOS sin ninguna limpieza
        df.to_csv(RAW_FILE, index=False)
        
        logging.info(f"✅ Datos RAW extraídos: {len(df)} registros")
        logging.info(f"✅ Archivo guardado en: {RAW_FILE}")
        logging.info(f"⚠️  Datos contienen: {df.isnull().sum().sum()} valores nulos")
        logging.info(f"⚠️  Datos contienen: {df.duplicated().sum()} duplicados")
        
        context['task_instance'].xcom_push(key='raw_records', value=len(df))
        context['task_instance'].xcom_push(key='raw_nulls', value=int(df.isnull().sum().sum()))
        
        return RAW_FILE
        
    except Exception as e:
        logging.error(f"❌ Error en extracción: {str(e)}")
        raise


def load_raw_to_postgres(**context):
    """
    LOAD: Carga datos RAW a Postgres SIN NINGUNA TRANSFORMACIÓN
    Usa conexión directa sin Hook
    """
    try:
        logging.info("🔵 FASE LOAD: Cargando datos RAW a Postgres...")
        
        # Verificar que el archivo existe
        if not os.path.exists(RAW_FILE):
            raise FileNotFoundError(f"No se encontró el archivo: {RAW_FILE}")
        
        # Leer datos crudos
        df = pd.read_csv(RAW_FILE, parse_dates=['timestamp', 'hora_programada', 'hora_real'])
        
        logging.info(f"📄 Archivo leído: {len(df)} registros")
        
        # Crear conexión directa a Postgres
        engine = create_engine(POSTGRES_CONN)
        
        logging.info("🔌 Conectando a Postgres...")
        
        # CRÍTICO: Cargar datos RAW sin modificaciones
        df.to_sql(
            'raw_data_transport',
            engine,
            if_exists='replace',
            index=False,
            method='multi',
            chunksize=1000
        )
        
        logging.info(f"✅ {len(df)} registros RAW cargados a tabla 'raw_data_transport'")
        logging.info("✅ Datos cargados SIN transformaciones (arquitectura ELT)")
        
        # Verificar carga
        with engine.connect() as conn:
            result = conn.execute("SELECT COUNT(*) FROM raw_data_transport")
            count = result.fetchone()[0]
            logging.info(f"✅ Verificación: {count} registros en tabla RAW")
            
            # Verificar que mantiene valores nulos
            result_nulls = conn.execute("""
                SELECT COUNT(*) FROM raw_data_transport 
                WHERE pasajeros_subieron IS NULL OR temperatura_exterior IS NULL
            """)
            nulls = result_nulls.fetchone()[0]
            logging.info(f"⚠️  Tabla RAW contiene {nulls} registros con valores nulos (correcto)")
        
        engine.dispose()
        
        context['task_instance'].xcom_push(key='loaded_records', value=count)
        
        return True
        
    except Exception as e:
        logging.error(f"❌ Error en carga RAW: {str(e)}")
        logging.error(f"   Tipo de error: {type(e).__name__}")
        raise


# SQL para transformaciones (se ejecuta DESPUÉS de la carga)
transform_sql = """
-- FASE TRANSFORM: Transformaciones SQL dentro de Postgres
-- Los datos RAW permanecen intactos en raw_data_transport
-- Resultados transformados van a analytics_transport

DROP TABLE IF EXISTS analytics_transport;

CREATE TABLE analytics_transport AS
WITH cleaned_data AS (
    -- Paso 1: Limpieza básica
    SELECT 
        timestamp,
        ruta,
        numero_bus::INTEGER as numero_bus,
        
        -- Manejar valores nulos con valores por defecto
        COALESCE(pasajeros_subieron, 8) as pasajeros_subieron,
        COALESCE(
            CASE 
                WHEN pasajeros_bajaron < 0 THEN 6
                ELSE pasajeros_bajaron 
            END, 
            6
        ) as pasajeros_bajaron,
        
        capacidad_maxima,
        hora_programada,
        hora_real,
        
        -- Limpiar temperatura (remover outliers 999)
        CASE 
            WHEN temperatura_exterior > 100 THEN 25.0
            WHEN temperatura_exterior IS NULL THEN 25.0
            ELSE temperatura_exterior
        END as temperatura_exterior,
        
        latitud,
        longitud,
        
        -- Crear row_number para eliminar duplicados
        ROW_NUMBER() OVER (
            PARTITION BY timestamp, ruta, numero_bus 
            ORDER BY timestamp
        ) as rn
        
    FROM raw_data_transport
),

deduped_data AS (
    -- Paso 2: Eliminar duplicados
    SELECT * FROM cleaned_data WHERE rn = 1
),

enhanced_data AS (
    -- Paso 3: Feature Engineering
    SELECT 
        *,
        -- Retraso en minutos
        EXTRACT(EPOCH FROM (hora_real - hora_programada))/60 as retraso_minutos,
        
        -- Día de la semana
        TO_CHAR(timestamp, 'Day') as dia_semana,
        
        -- Periodo del día
        CASE 
            WHEN EXTRACT(HOUR FROM timestamp) BETWEEN 0 AND 5 THEN 'Madrugada'
            WHEN EXTRACT(HOUR FROM timestamp) BETWEEN 6 AND 11 THEN 'Mañana'
            WHEN EXTRACT(HOUR FROM timestamp) BETWEEN 12 AND 17 THEN 'Tarde'
            ELSE 'Noche'
        END as periodo_dia,
        
        -- Hora pico
        CASE 
            WHEN EXTRACT(HOUR FROM timestamp) IN (7, 8, 9, 17, 18, 19) 
            THEN TRUE 
            ELSE FALSE 
        END as es_hora_pico,
        
        -- Ocupación acumulativa
        SUM(pasajeros_subieron - pasajeros_bajaron) OVER (
            PARTITION BY numero_bus, DATE(timestamp) 
            ORDER BY timestamp
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) as ocupacion_actual
        
    FROM deduped_data
),

final_data AS (
    -- Paso 4: Cálculos finales
    SELECT 
        timestamp,
        ruta,
        numero_bus,
        pasajeros_subieron,
        pasajeros_bajaron,
        capacidad_maxima,
        hora_programada,
        hora_real,
        temperatura_exterior,
        latitud,
        longitud,
        retraso_minutos,
        dia_semana,
        periodo_dia,
        es_hora_pico,
        GREATEST(ocupacion_actual, 0) as ocupacion_actual,
        
        -- Porcentaje de ocupación
        ROUND((GREATEST(ocupacion_actual, 0)::NUMERIC / capacidad_maxima * 100)::NUMERIC, 2) as porcentaje_ocupacion,
        
        -- Clasificación de puntualidad
        CASE 
            WHEN retraso_minutos <= 2 THEN 'A Tiempo'
            WHEN retraso_minutos <= 5 THEN 'Retraso Leve'
            ELSE 'Retraso Grave'
        END as clasificacion_puntualidad,
        
        -- Clasificación de ocupación
        CASE 
            WHEN (GREATEST(ocupacion_actual, 0)::NUMERIC / capacidad_maxima * 100) < 30 THEN 'Baja'
            WHEN (GREATEST(ocupacion_actual, 0)::NUMERIC / capacidad_maxima * 100) < 70 THEN 'Media'
            ELSE 'Alta'
        END as nivel_ocupacion,
        
        -- Timestamp de procesamiento
        CURRENT_TIMESTAMP as processed_at
        
    FROM enhanced_data
    WHERE ocupacion_actual >= 0
)

SELECT * FROM final_data;

-- Crear índices para mejorar performance
CREATE INDEX idx_analytics_timestamp ON analytics_transport(timestamp);
CREATE INDEX idx_analytics_ruta ON analytics_transport(ruta);
CREATE INDEX idx_analytics_periodo ON analytics_transport(periodo_dia);
CREATE INDEX idx_analytics_puntualidad ON analytics_transport(clasificacion_puntualidad);

-- Log de estadísticas
DO $$
DECLARE
    raw_count INTEGER;
    analytics_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO raw_count FROM raw_data_transport;
    SELECT COUNT(*) INTO analytics_count FROM analytics_transport;
    
    RAISE NOTICE '======================================';
    RAISE NOTICE 'RESUMEN DE TRANSFORMACIÓN ELT';
    RAISE NOTICE '======================================';
    RAISE NOTICE 'Registros en RAW: %', raw_count;
    RAISE NOTICE 'Registros en ANALYTICS: %', analytics_count;
    RAISE NOTICE 'Registros limpiados: %', raw_count - analytics_count;
    RAISE NOTICE '======================================';
END $$;
"""


def export_analytics_to_file(**context):
    """
    Exporta tabla analytics a Parquet
    """
    try:
        logging.info("🔵 Exportando datos ANALYTICS a Parquet...")
        
        engine = create_engine(POSTGRES_CONN)
        
        # Leer datos transformados
        df = pd.read_sql_table('analytics_transport', engine)
        
        # Guardar en formato Parquet
        df.to_parquet(ANALYTICS_FILE, index=False, compression='snappy')
        
        logging.info(f"✅ {len(df)} registros exportados a Parquet")
        logging.info(f"✅ Archivo: {ANALYTICS_FILE}")
        
        engine.dispose()
        
        context['task_instance'].xcom_push(key='analytics_records', value=len(df))
        
        return ANALYTICS_FILE
        
    except Exception as e:
        logging.error(f"❌ Error exportando analytics: {str(e)}")
        raise


def generate_quality_report(**context):
    """
    Genera reporte de calidad comparando RAW vs ANALYTICS
    """
    try:
        logging.info("🔵 Generando reporte de calidad de datos...")
        
        engine = create_engine(POSTGRES_CONN)
        
        with engine.connect() as conn:
            # Contar registros
            raw_count = conn.execute("SELECT COUNT(*) FROM raw_data_transport").fetchone()[0]
            analytics_count = conn.execute("SELECT COUNT(*) FROM analytics_transport").fetchone()[0]
            
            # Contar problemas en RAW
            nulls = conn.execute("""
                SELECT COUNT(*) FROM raw_data_transport 
                WHERE pasajeros_subieron IS NULL 
                   OR temperatura_exterior IS NULL 
                   OR pasajeros_bajaron IS NULL
            """).fetchone()[0]
            
            # Estadísticas de ANALYTICS
            stats = conn.execute("""
                SELECT 
                    AVG(porcentaje_ocupacion) as ocupacion_promedio,
                    AVG(retraso_minutos) as retraso_promedio,
                    COUNT(DISTINCT ruta) as rutas_unicas,
                    COUNT(DISTINCT numero_bus) as buses_unicos,
                    SUM(CASE WHEN clasificacion_puntualidad = 'A Tiempo' THEN 1 ELSE 0 END)::FLOAT / COUNT(*) * 100 as tasa_puntualidad
                FROM analytics_transport
            """).fetchone()
        
        report = {
            'fecha_proceso': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'raw_registros': raw_count,
            'raw_problemas': nulls,
            'analytics_registros': analytics_count,
            'registros_limpiados': raw_count - analytics_count,
            'ocupacion_promedio': round(stats[0], 2),
            'retraso_promedio': round(stats[1], 2),
            'rutas_unicas': stats[2],
            'buses_unicos': stats[3],
            'tasa_puntualidad': round(stats[4], 2)
        }
        
        logging.info("=" * 60)
        logging.info("REPORTE DE CALIDAD DE DATOS - PIPELINE ELT")
        logging.info("=" * 60)
        for key, value in report.items():
            logging.info(f"{key}: {value}")
        logging.info("=" * 60)
        
        engine.dispose()
        
        context['task_instance'].xcom_push(key='quality_report', value=report)
        
        return report
        
    except Exception as e:
        logging.error(f"❌ Error generando reporte: {str(e)}")
        raise


# Definir tareas
task_extract = PythonOperator(
    task_id='extract_raw_data',
    python_callable=extract_data,
    dag=dag,
)

task_load_raw = PythonOperator(
    task_id='load_raw_to_postgres',
    python_callable=load_raw_to_postgres,
    dag=dag,
)

task_transform = PostgresOperator(
    task_id='transform_in_postgres',
    postgres_conn_id='postgres_default',
    sql=transform_sql,
    dag=dag,
)

task_export = PythonOperator(
    task_id='export_analytics_to_parquet',
    python_callable=export_analytics_to_file,
    dag=dag,
)

task_quality_report = PythonOperator(
    task_id='generate_quality_report',
    python_callable=generate_quality_report,
    dag=dag,
)

# Flujo ELT
task_extract >> task_load_raw >> task_transform >> [task_export, task_quality_report]