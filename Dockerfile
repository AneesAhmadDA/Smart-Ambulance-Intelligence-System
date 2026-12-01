FROM python:3.13-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY simulator ./simulator

RUN useradd --create-home --shell /bin/bash simulatoruser

USER simulatoruser

CMD ["python", "-m", "simulator.main"]