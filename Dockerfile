# Dockerfile
# -----------------------------------------------------------------------------
# Imagen base liviana con Python 3.10 (como pide la consigna)
# -----------------------------------------------------------------------------
FROM python:3.10-slim

# -----------------------------------------------------------------------------
# Configuración de Python para contenedores:
#  - No escribir .pyc
#  - Logs sin buffer (útil para verlos en 'docker logs')
# -----------------------------------------------------------------------------
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# -----------------------------------------------------------------------------
# Instalar dependencias del sistema mínimas (compilación, certificados)
# * Si no compilas nada, podrías quitar build-essential para una imagen aún más chica.
# -----------------------------------------------------------------------------
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

# -----------------------------------------------------------------------------
# Directorio de trabajo dentro del contenedor
# -----------------------------------------------------------------------------
WORKDIR /app

# -----------------------------------------------------------------------------
# Copiar e instalar dependencias de Python desde requirements.txt
# (usar capa separada mejora caching de Docker)
# -----------------------------------------------------------------------------
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# -----------------------------------------------------------------------------
# Copiar el código de la app (scripts) al contenedor
# -----------------------------------------------------------------------------
COPY scripts/ ./scripts/

# -----------------------------------------------------------------------------
# Crear la carpeta de salida (raw). Luego montaremos un volumen para persistir.
# -----------------------------------------------------------------------------
RUN mkdir -p data/raw

# -----------------------------------------------------------------------------
# Variables de entorno por defecto (se pueden sobreescribir en 'docker run')
# -----------------------------------------------------------------------------
ENV RAW_DIR=data/raw \
    MODE=api \
    WRITE_PARQUET=true

# -----------------------------------------------------------------------------
# ENTRYPOINT claro:
#  - Usamos 'python -m' para ejecutar el módulo scripts.entrypoint
#  - Esto permite que 'scripts' se trate como paquete importable
# -----------------------------------------------------------------------------
ENTRYPOINT ["python", "-m", "scripts.entrypoint"]
