FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# common/, contracts/, server/, client/ (los scripts de BD y pruebas no van en la imagen)
COPY common ./common
COPY contracts ./contracts
COPY server ./server
COPY client ./client
ENV PYTHONPATH=/app
# el comando concreto lo fija docker-compose.yml para cada módulo
CMD ["python", "-m", "server.erp_mock.app"]
