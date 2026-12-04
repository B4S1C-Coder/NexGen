FROM python:3.12-slim
WORKDIR /app
COPY nexgen_shared/ /app/nexgen_shared/
COPY telemetry/ /app/telemetry/
RUN pip install --no-cache-dir -e /app/nexgen_shared && pip install --no-cache-dir -e /app/telemetry
WORKDIR /app/telemetry
EXPOSE 8003
CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8003"]
