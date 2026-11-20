FROM python:3.11-slim

WORKDIR /app

# Dependencias del sistema para compilar el driver de PostgreSQL si fuera necesario
RUN apt-get update && apt-get install -y libpq-dev gcc && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "main.py"]