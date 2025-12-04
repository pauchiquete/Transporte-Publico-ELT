# Troubleshooting

## Solución de Problemas Comunes

### Error: "Docker no está corriendo"

```powershell
# Abre Docker Desktop desde el menú inicio
# Espera a que esté completamente iniciado (icono verde)
# Luego intenta de nuevo
docker-compose up -d
```

### Error: "Puerto 8080 ya está en uso"

```powershell
# Ver qué está usando el puerto
netstat -ano | findstr :8080

# Detener el proceso (reemplaza PID con el número que aparece)
taskkill /PID <numero_pid> /F

# O usar otro puerto editando docker-compose.yml:
# Cambiar "8080:8080" por "8081:8080"
```

### Error: "No module named 'streamlit'"

```powershell
# Asegúrate de estar en la carpeta dashboard
cd dashboard

# Instalar de nuevo
pip install -r requirements.txt

# O instalar manualmente
pip install streamlit pandas plotly numpy pyarrow psycopg2-binary sqlalchemy
```

### Error: "Airflow muestra página en blanco"

```powershell
# Reiniciar servicios
docker-compose down
docker-compose up -d

# Esperar más tiempo (2 minutos)
Start-Sleep -Seconds 120
```

### Error: "Cannot connect to Postgres"

```powershell
# Verificar que Postgres está corriendo
docker ps | findstr postgres

# Ver logs de Postgres
docker-compose logs postgres

# Reiniciar Postgres
docker-compose restart postgres
```

### El DAG no aparece en Airflow

```powershell
# Verificar que el archivo está en la carpeta correcta
ls dags\transport_elt_dag.py

# Verificar logs del scheduler
docker-compose logs airflow-scheduler

# Reiniciar el scheduler
docker-compose restart airflow-scheduler
```

---

## Comandos Útiles de PowerShell

```powershell
# Ver servicios corriendo
docker-compose ps

# Ver logs de todos los servicios
docker-compose logs

# Ver logs de un servicio específico
docker-compose logs airflow-webserver
docker-compose logs airflow-scheduler
docker-compose logs postgres

# Seguir logs en tiempo real
docker-compose logs -f

# Reiniciar un servicio específico
docker-compose restart airflow-webserver

# Reiniciar todos los servicios
docker-compose restart

# Detener todos los servicios
docker-compose down

# Detener y eliminar volúmenes (limpieza completa)
docker-compose down -v

# Iniciar servicios de nuevo
docker-compose up -d
```

---

## Verificación de Instalación

### Checklist de Verificación:

```powershell
# 1. Docker está corriendo
docker ps

# 2. Servicios de Airflow están UP
docker-compose ps

# 3. Airflow UI accesible
# Abre: http://localhost:8080

# 4. Postgres está corriendo
docker exec -it proyecto-transporte-elt-postgres-1 psql -U airflow -c "SELECT 1"

# 5. Archivos están en su lugar
ls dags\transport_elt_dag.py
ls dashboard\app.py
ls docker-compose.yml

# 6. Dashboard se puede iniciar
cd dashboard
streamlit run app.py
```

---

## Flujo de Trabajo Típico

```powershell
# Día 1: Configuración inicial
cd proyecto-transporte-elt 

# Cada vez que trabajes:
# 1. Iniciar Docker Desktop
# 2. Iniciar servicios
docker-compose up -d

# 3. Verificar que Airflow esté listo
# Abre http://localhost:8080

# 4. Ejecutar DAG en Airflow UI

# 5. Ver dashboard
cd dashboard
streamlit run app.py

# Al terminar:
docker-compose down
```
---

## Consejos para Windows

1. **Usa PowerShell como Administrador** para evitar problemas de permisos

2. **Desactiva antivirus temporalmente** si Docker tiene problemas iniciando

3. **Asegúrate de que Docker Desktop esté configurado para usar WSL 2** (más rápido):
   - Settings → General → Use WSL 2 based engine

4. **Si tienes errores de línea de comandos**, usa las versiones cortas:
   ```powershell
   docker compose up -d  # En lugar de docker-compose
   ```