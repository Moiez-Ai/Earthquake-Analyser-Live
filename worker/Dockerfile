FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY transform.py metrics.py worker.py replay.py ./

# -u so the logs show up straight away in "docker compose logs"
CMD ["python", "-u", "worker.py"]
