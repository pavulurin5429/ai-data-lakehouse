FROM python:3.11-slim

WORKDIR /app
COPY . .

RUN pip install --no-cache-dir \
    streamlit==1.35.0 \
    httpx==0.27.0 \
    pandas==2.2.2 \
    pyvis==0.3.2 \
    numpy==1.26.4 \
    altair==5.3.0

EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
