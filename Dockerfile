FROM python:3.11.11-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --create-home --uid 10001 evapp
COPY app ./app
COPY tests ./tests
COPY sql ./sql
USER evapp
CMD ["python", "-m", "app.producer"]
