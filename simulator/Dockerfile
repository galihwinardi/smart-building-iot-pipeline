FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY sensor_simulator.py .

# Jalankan sebagai user biasa (bukan root) -> praktik keamanan container
RUN useradd --create-home appuser
USER appuser

CMD ["python", "-u", "sensor_simulator.py"]
