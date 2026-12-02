FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

COPY requirements.txt /app/frontend/requirements.txt
RUN pip install --no-cache-dir -r /app/frontend/requirements.txt

COPY . /app/frontend

RUN mkdir -p /tmp/frontend_data

EXPOSE 8000

CMD ["uvicorn", "frontend.main:app", "--host", "0.0.0.0", "--port", "8000"]
